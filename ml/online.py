"""z-score glissant EN LIGNE (message par message), pour le consommateur Kafka.

Même logique que `ml.detectors.zscore_detector` (qui travaille sur un tableau
complet) : la référence porte sur les `window` mesures PRÉCÉDENTES de l'appareil,
la mesure courante est exclue, `min_periods` valeurs valides sont nécessaires,
et l'écart-type est plafonné par le bas (MIN_STD). Les tests vérifient que les
deux versions donnent les mêmes scores.
"""
from __future__ import annotations

import math
from collections import defaultdict, deque
from dataclasses import dataclass

from ml.detectors import MEASURES, MIN_STD


@dataclass(frozen=True)
class Detection:
    score: float | None                      # |z| maximal, None si pas assez d'historique
    flagged: tuple[tuple[str, float], ...]   # (grandeur, |z|) au-dessus du seuil

    @property
    def is_anomaly(self) -> bool:
        return bool(self.flagged)


class OnlineZScore:
    def __init__(self, window: int = 60, threshold: float = 3.0, min_periods: int = 10) -> None:
        if window < 2 or min_periods < 2 or min_periods > window:
            raise ValueError("il faut 2 <= min_periods <= window")
        if threshold <= 0:
            raise ValueError("threshold doit être > 0")
        self.window = window
        self.threshold = threshold
        self.min_periods = min_periods
        self._history: dict[tuple[str, str], deque] = defaultdict(lambda: deque(maxlen=window))

    def update(self, device_id: str, values: dict) -> Detection:
        """Note la mesure courante contre le passé, puis l'ajoute à l'historique."""
        scores: dict[str, float] = {}
        for name in MEASURES:
            history = self._history[(device_id, name)]
            value = values.get(name)
            if value is not None and not math.isnan(value):
                valid = [v for v in history if v is not None]
                if len(valid) >= self.min_periods:
                    mean = sum(valid) / len(valid)
                    variance = sum((v - mean) ** 2 for v in valid) / (len(valid) - 1)
                    std = max(math.sqrt(variance), MIN_STD[name])
                    scores[name] = abs(value - mean) / std
            history.append(None if value is None or math.isnan(value) else float(value))

        if not scores:
            return Detection(score=None, flagged=())
        flagged = tuple((n, s) for n, s in scores.items() if s > self.threshold)
        return Detection(score=max(scores.values()), flagged=flagged)
