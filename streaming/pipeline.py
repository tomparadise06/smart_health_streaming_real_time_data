"""Traitement continu (M4) : le coeur, SANS Kafka (donc testable seul).

Pour chaque message brut de `health.raw` :
    validation -> déduplication -> contrôle de séquence -> contrôle d'horloge
    -> mise à NaN des valeurs invraisemblables -> fenêtre glissante 60 s
    -> détection d'anomalie (z-score en ligne)
et produit des événements pour `health.clean` et `health.alerts`.

Deux sortes d'alertes dans `health.alerts`, distinguées par `alert_type` :
- "technical" : message invalide, trou de `seq`, dérive d'horloge ;
- "anomaly"   : une mesure s'écarte de l'historique de l'appareil.
Une alerte algorithmique n'est PAS un diagnostic médical.

`label_anomaly` (vérité terrain synthétique) reste dans l'événement nettoyé pour
l'évaluation, mais n'est jamais lu par la détection et ne figure pas dans les alertes.
"""
from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from datetime import datetime

from ml.online import OnlineZScore
from streaming.dedup import Deduplicator
from streaming.validation import PLAUSIBLE_RANGES, parse_timestamp_utc, validate
from streaming.window import SlidingWindow

TOPIC_CLEAN = "health.clean"
TOPIC_ALERTS = "health.alerts"
MEASURES = ("heart_rate_bpm", "spo2_pct", "temperature_c")
MAX_TRACKED_GAP = 10_000   # au-delà, un trou est compté mais plus suivi mesure par mesure


@dataclass(frozen=True)
class Output:
    topic: str
    key: str
    value: dict


@dataclass
class Metrics:
    received: int = 0
    unparseable: int = 0
    invalid: int = 0
    duplicates: int = 0
    processed: int = 0
    seq_gaps: int = 0           # nombre de trous détectés (alertes émises)
    out_of_order: int = 0       # messages arrivés après un numéro plus grand
    recovered_late: int = 0     # messages « manquants » finalement arrivés en retard
    clock_drift: int = 0
    late_dropped: int = 0       # trop vieux pour la fenêtre
    anomaly_messages: int = 0


def _iso(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


class Pipeline:
    def __init__(
        self,
        window_seconds: float = 60,
        dedup_size: int = 100_000,
        drift_threshold_s: float = 5.0,
        detector: OnlineZScore | None = None,
    ) -> None:
        self.dedup = Deduplicator(dedup_size)
        self.window = SlidingWindow(window_seconds)
        self.detector = detector or OnlineZScore()
        self.drift_threshold_s = drift_threshold_s
        self.metrics = Metrics()
        self._last_seq: dict[str, int] = {}
        self._missing: dict[str, set[int]] = {}

    # -- API ------------------------------------------------------------------

    def process(self, message: object, ingest_time: datetime | None = None) -> list[Output]:
        """Traite un message déjà décodé. `ingest_time` : heure d'arrivée dans Kafka (UTC)."""
        if ingest_time is not None and ingest_time.tzinfo is None:
            raise ValueError("ingest_time doit avoir un fuseau (UTC)")
        m = self.metrics
        m.received += 1

        result = validate(message)
        if not result.contract_ok:
            m.invalid += 1
            return [self._technical("invalid_message", message, ingest_time,
                                    reasons=list(result.reasons))]

        if self.dedup.is_duplicate(message["event_id"]):
            m.duplicates += 1
            return []

        outputs: list[Output] = []
        device = message["device_id"]
        event_time = parse_timestamp_utc(message["timestamp_utc"])

        outputs += self._check_sequence(device, message, ingest_time)

        ingest_delay = None
        if ingest_time is not None:
            ingest_delay = (ingest_time - event_time).total_seconds()
            if abs(ingest_delay) > self.drift_threshold_s:
                m.clock_drift += 1
                outputs.append(self._technical("clock_drift", message, ingest_time,
                                               drift_s=round(ingest_delay, 3)))

        values = {name: self._usable(name, message[name]) for name in MEASURES}

        detection = self.detector.update(device, values)
        stats = self.window.add(device, event_time, values)
        if stats is None:
            m.late_dropped += 1

        clean = dict(message)
        clean.update(values)
        clean["quality_flag"] = result.quality_flag
        if ingest_time is not None:
            clean["ingest_time"] = _iso(ingest_time)
            clean["ingest_delay_s"] = round(ingest_delay, 3)
        if stats is not None:
            clean["window_60s"] = {
                "window_end": _iso(stats.window_end),
                "n_messages": stats.n_messages,
                **{name: asdict(getattr(stats, name)) for name in MEASURES},
            }
        outputs.append(Output(TOPIC_CLEAN, device, clean))

        if detection.is_anomaly:
            m.anomaly_messages += 1
            outputs.append(Output(TOPIC_ALERTS, device, {
                "alert_type": "anomaly",
                "method": "zscore",
                "device_id": device,
                "event_id": message["event_id"],
                "timestamp_utc": message["timestamp_utc"],
                "ingest_time": _iso(ingest_time) if ingest_time else None,
                "measures": [
                    {"measure": name, "value": values[name], "score": round(score, 2)}
                    for name, score in detection.flagged
                ],
            }))

        m.processed += 1
        return outputs

    def snapshot(self) -> dict:
        """Compteurs pour la validation expérimentale (M8)."""
        data = asdict(self.metrics)
        data["lost_messages"] = sum(len(s) for s in self._missing.values())
        data["duplicate_rate"] = round(self.dedup.duplicate_rate, 6)
        return data

    # -- Étapes ---------------------------------------------------------------

    @staticmethod
    def _usable(name: str, value: object) -> float | None:
        low, high = PLAUSIBLE_RANGES[name]
        if value is None or isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        if math.isnan(value) or not low <= value <= high:
            return None
        return float(value)

    def _check_sequence(self, device: str, message: dict, ingest_time) -> list[Output]:
        m = self.metrics
        seq = message["seq"]
        last = self._last_seq.get(device)
        out: list[Output] = []
        if last is None:
            self._last_seq[device] = seq
            return out
        if seq > last + 1:
            gap = seq - last - 1
            m.seq_gaps += 1
            if gap <= MAX_TRACKED_GAP:
                self._missing.setdefault(device, set()).update(range(last + 1, seq))
            out.append(self._technical("seq_gap", message, ingest_time,
                                       expected=last + 1, got=seq, missing=gap))
        if seq > last:
            self._last_seq[device] = seq
        else:
            m.out_of_order += 1
            missing = self._missing.get(device)
            if missing and seq in missing:
                missing.discard(seq)
                m.recovered_late += 1
        return out

    @staticmethod
    def _technical(kind: str, message: object, ingest_time, **details) -> Output:
        info = message if isinstance(message, dict) else {}
        device = info.get("device_id") if isinstance(info.get("device_id"), str) else "unknown"
        return Output(TOPIC_ALERTS, device or "unknown", {
            "alert_type": "technical",
            "kind": kind,
            "device_id": device,
            "event_id": info.get("event_id"),
            "timestamp_utc": info.get("timestamp_utc"),
            "ingest_time": _iso(ingest_time) if ingest_time else None,
            **details,
        })
