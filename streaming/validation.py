"""Validation d'un message du contrat de données v1.0 (tâche M4).

Étape 1 de la chaîne du consommateur : validation -> doublons -> valeurs
manquantes -> fenêtre 60 s -> détection.

Ce module est SANS ÉTAT : il juge un seul message, sans mémoire des précédents.
Les contrôles qui demandent de la mémoire (séquence `seq` par appareil, dérive
d'horloge, doublons `event_id`) sont faits ailleurs dans le consommateur.

Deux niveaux de résultat :
- contrat violé (champ absent, mauvais type, UUID invalide...) : `contract_ok`
  vaut False et `quality_flag` vaut None. Le message est à écarter (ou à envoyer
  dans une file d'erreurs), on ne peut pas lui faire confiance.
- contrat respecté : `quality_flag` vaut `ok`, `missing` ou `suspect`, selon
  les valeurs mesurées.

Les plages ci-dessous sont des limites PHYSIQUES plausibles, pas des seuils
d'anomalie. Un pic cardiaque à 128 bpm reste `ok` : c'est au détecteur (M5) de
le signaler. Seule une valeur quasi impossible est `suspect`.
"""
from __future__ import annotations

import math
import uuid
from dataclasses import dataclass
from datetime import datetime

SCHEMA_VERSION = "1.0"
ALLOWED_SOURCES = frozenset({"synthetic", "demo"})
ALLOWED_FLAGS = frozenset({"ok", "missing", "suspect"})

# Champs obligatoires du contrat v1.0 (voir README, section « contrat de données »).
REQUIRED_FIELDS = (
    "schema_version",
    "event_id",
    "device_id",
    "seq",
    "timestamp_utc",
    "heart_rate_bpm",
    "spo2_pct",
    "temperature_c",
    "source",
    "quality_flag",
    "label_anomaly",
)

# Plages physiques plausibles (bornes incluses).
PLAUSIBLE_RANGES = {
    "heart_rate_bpm": (30, 220),
    "spo2_pct": (70, 100),
    "temperature_c": (30.0, 43.0),
}


@dataclass(frozen=True)
class ValidationResult:
    contract_ok: bool
    quality_flag: str | None
    reasons: tuple[str, ...] = ()


def _is_number(value) -> bool:
    # bool est un sous-type de int en Python : on l'exclut explicitement.
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def parse_timestamp_utc(value) -> datetime | None:
    """Convertit un horodatage ISO 8601 avec fuseau en datetime, sinon None.

    Accepte le suffixe `Z` (ex. 2026-12-10T12:45:03.120Z). Un horodatage sans
    fuseau est refusé : l'heure d'événement doit être sans ambiguïté.
    """
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _contract_errors(message) -> list[str]:
    if not isinstance(message, dict):
        return ["le message n'est pas un objet JSON"]

    errors = [f"champ absent : {name}" for name in REQUIRED_FIELDS if name not in message]
    if errors:
        return errors

    if message["schema_version"] != SCHEMA_VERSION:
        errors.append(f"schema_version inattendue : {message['schema_version']!r}")

    event_id = message["event_id"]
    try:
        if not isinstance(event_id, str):
            raise ValueError
        uuid.UUID(event_id)
    except ValueError:
        errors.append(f"event_id n'est pas un UUID : {event_id!r}")

    device_id = message["device_id"]
    if not isinstance(device_id, str) or not device_id.strip():
        errors.append(f"device_id invalide : {device_id!r}")

    seq = message["seq"]
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
        errors.append(f"seq doit être un entier >= 0 : {seq!r}")

    if parse_timestamp_utc(message["timestamp_utc"]) is None:
        errors.append(
            f"timestamp_utc doit être un ISO 8601 avec fuseau : {message['timestamp_utc']!r}"
        )

    for name in PLAUSIBLE_RANGES:
        value = message[name]
        if value is not None and not _is_number(value):
            errors.append(f"{name} doit être un nombre ou null : {value!r}")

    if message["source"] not in ALLOWED_SOURCES:
        errors.append(f"source inconnue : {message['source']!r}")

    if message["quality_flag"] not in ALLOWED_FLAGS:
        errors.append(f"quality_flag inconnu : {message['quality_flag']!r}")

    label = message["label_anomaly"]
    if label is not None and not isinstance(label, str):
        errors.append(f"label_anomaly doit être une chaîne ou null : {label!r}")

    return errors


def validate(message) -> ValidationResult:
    """Valide un message et calcule son `quality_flag`.

    Le flag est recalculé à partir des mesures : on ne fait pas confiance à
    celui annoncé par l'ESP32. Si une mesure est absente ET une autre
    invraisemblable, `suspect` l'emporte (c'est le cas le plus grave).
    """
    errors = _contract_errors(message)
    if errors:
        return ValidationResult(False, None, tuple(errors))

    missing: list[str] = []
    suspect: list[str] = []
    for name, (low, high) in PLAUSIBLE_RANGES.items():
        value = message[name]
        if value is None:
            missing.append(f"{name} : valeur manquante")
        elif not math.isfinite(value) or not (low <= value <= high):
            suspect.append(f"{name}={value} hors de la plage [{low}, {high}]")

    if suspect:
        flag = "suspect"
    elif missing:
        flag = "missing"
    else:
        flag = "ok"
    return ValidationResult(True, flag, tuple(suspect + missing))
