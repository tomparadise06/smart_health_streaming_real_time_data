"""Déduplication par `event_id` (tâche M4).

MQTT QoS 1 garantit « au moins une fois » : un même message peut arriver
plusieurs fois (réémission après une perte d'accusé de réception). Le contrat
prévoit donc un `event_id` unique par mesure, et ce module écarte les répétitions.

La mémoire est BORNÉE : on retient les `max_size` identifiants les plus
récemment vus. Un doublon qui arriverait après l'oubli de son identifiant ne
serait pas détecté. Avec 3 appareils à ~1 message/s, 100 000 identifiants
couvrent plus de 9 heures : largement assez pour des réémissions QoS 1.
"""
from __future__ import annotations

from collections import OrderedDict
from collections.abc import Hashable


class Deduplicator:
    def __init__(self, max_size: int = 100_000) -> None:
        if max_size <= 0:
            raise ValueError("max_size doit être > 0")
        self._max_size = max_size
        self._seen: OrderedDict[Hashable, None] = OrderedDict()
        self.unique_count = 0
        self.duplicate_count = 0

    def is_duplicate(self, event_id: Hashable) -> bool:
        """Vrai si `event_id` a déjà été vu ; sinon l'enregistre et renvoie faux."""
        if event_id in self._seen:
            self._seen.move_to_end(event_id)  # vu récemment : on le garde plus longtemps
            self.duplicate_count += 1
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False)  # oublie le plus ancien
        self.unique_count += 1
        return False

    @property
    def duplicate_rate(self) -> float:
        """Part de doublons parmi les messages vus (pour les mesures de M8)."""
        total = self.unique_count + self.duplicate_count
        return self.duplicate_count / total if total else 0.0
