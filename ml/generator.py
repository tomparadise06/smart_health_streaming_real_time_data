"""Générateur de données synthétiques (contrat v1.0) pour les tâches M4 et M5.

Produit un flux de messages comme ceux des 3 ESP32, avec :
- des mesures de fond réalistes (FC, SpO2, température) propres à chaque appareil ;
- des anomalies injectées ET ÉTIQUETÉES dans `label_anomaly` (vérité terrain,
  réservée à l'évaluation des détecteurs, jamais utilisée pour détecter) ;
- des défauts de transport réalistes : valeurs manquantes, valeurs
  invraisemblables, doublons MQTT QoS 1, messages perdus (trous dans `seq`),
  léger désordre d'arrivée.

Tout est déterministe : même `seed`, mêmes paramètres, même flux.
Aucune valeur n'a de sens médical (données simulées).

Usage, depuis la racine du dépôt :
    python -m ml.generator --seed 42 --duration 3600 --out ml/data/synthetic_v1.jsonl
"""
from __future__ import annotations

import argparse
import json
import math
import random
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from streaming.validation import validate

SCHEMA_VERSION = "1.0"
DEFAULT_START = datetime(2026, 12, 10, 8, 0, 0, tzinfo=timezone.utc)

# type d'anomalie -> (grandeur touchée, durée de l'épisode en échantillons : min, max)
ANOMALY_TYPES = {
    "tachycardia_spike": ("heart_rate_bpm", (3, 6)),
    "desaturation": ("spo2_pct", (5, 10)),
    "fever": ("temperature_c", (10, 20)),
}

# Plages de l'anomalie : (franche, légère). Les légères sont plus dures à détecter.
ANOMALY_VALUES = {
    "tachycardia_spike": ((125, 185), (105, 125)),
    "desaturation": ((82, 90), (90, 93)),
    "fever": ((38.2, 39.5), (37.8, 38.2)),
}

# Valeurs de capteur défaillant (physiquement impossibles).
GLITCH_VALUES = {
    "heart_rate_bpm": (0, 300),
    "spo2_pct": (0, 130),
    "temperature_c": (0.0, 60.0),
}

MEASURES = ("heart_rate_bpm", "spo2_pct", "temperature_c")
ROUNDING = {"heart_rate_bpm": 1, "spo2_pct": 1, "temperature_c": 2}


def _check_rate(name: str, value: float) -> None:
    if not 0 <= value <= 1:
        raise ValueError(f"{name} doit être entre 0 et 1 (reçu {value})")


def _iso_utc(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def generate(
    seed: int = 42,
    n_devices: int = 3,
    duration_s: float = 3600,
    period_s: float = 1.0,
    start: datetime = DEFAULT_START,
    anomaly_rate: float = 0.05,
    mild_fraction: float = 0.3,
    null_rate: float = 0.01,
    suspect_rate: float = 0.002,
    duplicate_rate: float = 0.01,
    loss_rate: float = 0.002,
    disorder_rate: float = 0.005,
) -> list[dict]:
    """Renvoie les messages dans leur ordre d'arrivée (doublons et désordre inclus)."""
    if n_devices < 1:
        raise ValueError("n_devices doit être >= 1")
    if duration_s <= 0 or period_s <= 0:
        raise ValueError("duration_s et period_s doivent être > 0")
    for name, value in [
        ("anomaly_rate", anomaly_rate), ("mild_fraction", mild_fraction),
        ("null_rate", null_rate), ("suspect_rate", suspect_rate),
        ("duplicate_rate", duplicate_rate), ("loss_rate", loss_rate),
        ("disorder_rate", disorder_rate),
    ]:
        _check_rate(name, value)

    rng = random.Random(seed)
    n_samples = int(duration_s / period_s)
    kinds = list(ANOMALY_TYPES)
    # Pondération inverse de la durée : chaque type fournit à peu près autant d'échantillons.
    mean_lens = [sum(ANOMALY_TYPES[kind][1]) / 2 for kind in kinds]
    weights = [1 / length for length in mean_lens]
    mean_len = sum(w * length for w, length in zip(weights, mean_lens)) / sum(weights)
    # Un épisode ne peut pas en recouvrir un autre : on corrige pour tomber sur le taux voulu.
    p_start = 1.0 if anomaly_rate >= 1 else anomaly_rate / (mean_len * (1 - anomaly_rate))

    arrivals: list[tuple[datetime, dict]] = []
    for number in range(1, n_devices + 1):
        device_id = f"esp32-{number:02d}"
        base = {
            "heart_rate_bpm": rng.uniform(62, 82),
            "spo2_pct": rng.uniform(96.5, 98.5),
            "temperature_c": rng.uniform(36.4, 36.9),
        }
        phase = rng.uniform(0, 2 * math.pi)
        episode = None  # [type, échantillons restants, léger ?]

        for k in range(n_samples):
            t = k * period_s
            moment = start + timedelta(seconds=t, milliseconds=rng.randint(-20, 20))

            values = {
                "heart_rate_bpm": base["heart_rate_bpm"]
                + 4 * math.sin(2 * math.pi * t / 600 + phase) + rng.gauss(0, 1.5),
                "spo2_pct": min(100.0, base["spo2_pct"] + rng.gauss(0, 0.4)),
                "temperature_c": base["temperature_c"]
                + 0.1 * math.sin(2 * math.pi * t / 1800 + phase) + rng.gauss(0, 0.04),
            }

            label = None
            if episode is None and rng.random() < p_start:
                kind = rng.choices(kinds, weights)[0]
                low, high = ANOMALY_TYPES[kind][1]
                episode = [kind, rng.randint(low, high), rng.random() < mild_fraction]
            if episode is not None:
                kind, _, mild = episode
                measure = ANOMALY_TYPES[kind][0]
                low, high = ANOMALY_VALUES[kind][1 if mild else 0]
                values[measure] = rng.uniform(low, high)
                label = kind
                episode[1] -= 1
                if episode[1] == 0:
                    episode = None
            else:
                roll = rng.random()
                if roll < null_rate:
                    values[rng.choice(MEASURES)] = None
                elif roll < null_rate + suspect_rate:
                    measure = rng.choice(MEASURES)
                    values[measure] = rng.choice(GLITCH_VALUES[measure])

            if rng.random() < loss_rate:
                continue  # message perdu : `seq` garde son trou

            message = {
                "schema_version": SCHEMA_VERSION,
                "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "device_id": device_id,
                "seq": k,
                "timestamp_utc": _iso_utc(moment),
                **{
                    name: None if values[name] is None else round(values[name], ROUNDING[name])
                    for name in MEASURES
                },
                "source": "synthetic",
                "quality_flag": "ok",
                "label_anomaly": label,
            }
            message["quality_flag"] = validate(message).quality_flag
            arrivals.append((moment, message))

    arrivals.sort(key=lambda item: item[0])

    # Doublons MQTT QoS 1 : le même message (même event_id) revient 0 à 2 rangs plus tard.
    stream: list[dict] = []
    pending: list[tuple[int, dict]] = []
    for _, message in arrivals:
        stream.append(message)
        if rng.random() < duplicate_rate:
            pending.append((len(stream) + rng.randint(0, 2), dict(message)))
        due = [item for item in pending if item[0] <= len(stream)]
        for item in due:
            stream.append(item[1])
            pending.remove(item)
    stream.extend(copy for _, copy in pending)

    # Léger désordre d'arrivée : deux messages voisins échangent leur place.
    for i in range(len(stream) - 1):
        if rng.random() < disorder_rate:
            stream[i], stream[i + 1] = stream[i + 1], stream[i]

    return stream


def write_jsonl(messages: list[dict], path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for message in messages:
            handle.write(json.dumps(message, ensure_ascii=False) + "\n")
    return path


def summarize(messages: list[dict]) -> str:
    unique = {m["event_id"]: m for m in messages}
    labels = Counter(m["label_anomaly"] for m in unique.values() if m["label_anomaly"])
    flags = Counter(m["quality_flag"] for m in unique.values())
    anomalies = sum(labels.values())
    lines = [
        f"{len(messages)} messages reçus, {len(unique)} uniques, {len(messages) - len(unique)} doublons",
        f"anomalies étiquetées : {anomalies} ({anomalies / len(unique):.1%}) " + str(dict(labels)),
        f"quality_flag : {dict(flags)}",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Génère des données synthétiques (contrat v1.0).")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--devices", type=int, default=3)
    parser.add_argument("--duration", type=float, default=3600, help="durée simulée en secondes")
    parser.add_argument("--period", type=float, default=1.0, help="secondes entre deux mesures")
    parser.add_argument("--anomaly-rate", type=float, default=0.05)
    parser.add_argument("--out", default="ml/data/synthetic_v1.jsonl")
    args = parser.parse_args(argv)

    messages = generate(
        seed=args.seed,
        n_devices=args.devices,
        duration_s=args.duration,
        period_s=args.period,
        anomaly_rate=args.anomaly_rate,
    )
    path = write_jsonl(messages, args.out)
    print(f"écrit : {path}")
    print(summarize(messages))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
