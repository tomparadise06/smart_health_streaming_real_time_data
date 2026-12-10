"""Fenêtre glissante de 60 s par appareil (tâche M4).

Pour chaque appareil, on garde les mesures des 60 dernières secondes et on en
calcule moyenne, min, max et nombre de valeurs, pour chaque grandeur.

Règles :
- Le temps est celui de la MESURE (`timestamp_utc`), pas celui de l'arrivée.
- La fenêtre est (dernier_instant - 60 s ; dernier_instant] : une mesure qui a
  exactement 60 s de moins que la plus récente est déjà sortie.
- Un message en retard mais encore dans la fenêtre est compté (désordre MQTT).
  Un message plus vieux que la fenêtre est ignoré (`late_dropped`).
- Les valeurs `None` sont ignorées dans les calculs. Le consommateur doit donc
  passer `None` pour une valeur `suspect` s'il ne veut pas qu'elle fausse la moyenne.
"""
from __future__ import annotations

from bisect import bisect_right, insort_right
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import NamedTuple

MEASURES = ("heart_rate_bpm", "spo2_pct", "temperature_c")


class _Entry(NamedTuple):
    timestamp: datetime
    values: tuple  # une valeur (ou None) par élément de MEASURES


@dataclass(frozen=True)
class MeasureStats:
    mean: float | None
    min: float | None
    max: float | None
    count: int


@dataclass(frozen=True)
class WindowStats:
    device_id: str
    window_end: datetime
    n_messages: int
    heart_rate_bpm: MeasureStats
    spo2_pct: MeasureStats
    temperature_c: MeasureStats


def _stats(values: list[float]) -> MeasureStats:
    if not values:
        return MeasureStats(None, None, None, 0)
    return MeasureStats(sum(values) / len(values), min(values), max(values), len(values))


class SlidingWindow:
    def __init__(self, window_seconds: float = 60) -> None:
        if window_seconds <= 0:
            raise ValueError("window_seconds doit être > 0")
        self._window = timedelta(seconds=window_seconds)
        self._entries: dict[str, list[_Entry]] = {}
        self.late_dropped = 0

    def add(self, device_id: str, timestamp: datetime, measures: dict) -> WindowStats | None:
        """Ajoute une mesure et renvoie les stats de la fenêtre de l'appareil.

        Renvoie None si la mesure est trop ancienne pour la fenêtre (ignorée).
        `measures` contient les clés de MEASURES ; une clé absente vaut None.
        """
        if timestamp.tzinfo is None:
            raise ValueError("timestamp doit avoir un fuseau horaire (UTC)")

        entries = self._entries.setdefault(device_id, [])
        newest = max(timestamp, entries[-1].timestamp) if entries else timestamp

        if timestamp <= newest - self._window:
            self.late_dropped += 1
            return None

        entry = _Entry(timestamp, tuple(measures.get(name) for name in MEASURES))
        insort_right(entries, entry, key=lambda e: e.timestamp)

        # Sort de la fenêtre tout ce qui a 60 s ou plus de retard sur le plus récent.
        cutoff = newest - self._window
        del entries[: bisect_right(entries, cutoff, key=lambda e: e.timestamp)]

        return self._stats_for(device_id, entries)

    def _stats_for(self, device_id: str, entries: list[_Entry]) -> WindowStats:
        per_measure = []
        for i in range(len(MEASURES)):
            per_measure.append(_stats([e.values[i] for e in entries if e.values[i] is not None]))
        return WindowStats(
            device_id=device_id,
            window_end=entries[-1].timestamp,
            n_messages=len(entries),
            heart_rate_bpm=per_measure[0],
            spo2_pct=per_measure[1],
            temperature_c=per_measure[2],
        )
