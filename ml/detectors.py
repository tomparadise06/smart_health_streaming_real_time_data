"""Détecteurs d'anomalies (tâche M5) : z-score glissant vs Isolation Forest.

Règle d'or : `label_anomaly` (vérité terrain) n'est JAMAIS utilisé pour détecter.
Il ne sert qu'à évaluer (voir ml/evaluate.py).

Les deux détecteurs reçoivent un DataFrame produit par `to_frame` et renvoient
un score par ligne et un booléen « anomalie ». Une valeur invraisemblable ou
manquante est traitée comme absente (NaN) : c'est le travail de la validation,
pas de la détection.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

from streaming.validation import PLAUSIBLE_RANGES, parse_timestamp_utc, validate

MEASURES = ("heart_rate_bpm", "spo2_pct", "temperature_c")

# Écart-type minimal par grandeur : évite qu'une série quasi constante
# (SpO2 plafonnée à 100) produise des z-scores gigantesques.
MIN_STD = {"heart_rate_bpm": 1.0, "spo2_pct": 0.3, "temperature_c": 0.03}


def to_frame(messages: list[dict]) -> pd.DataFrame:
    """Messages bruts -> DataFrame propre, trié par appareil puis par temps d'événement.

    - doublons retirés (même event_id) ;
    - messages hors contrat retirés ;
    - mesure manquante ou hors plage physique -> NaN.
    """
    seen: set[str] = set()
    rows = []
    for message in messages:
        if message.get("event_id") in seen or not validate(message).contract_ok:
            continue
        seen.add(message["event_id"])
        row = {
            "event_id": message["event_id"],
            "device_id": message["device_id"],
            "seq": message["seq"],
            "timestamp": parse_timestamp_utc(message["timestamp_utc"]),
            "quality_flag": validate(message).quality_flag,
            "label_anomaly": message["label_anomaly"],
        }
        for name in MEASURES:
            value = message[name]
            low, high = PLAUSIBLE_RANGES[name]
            ok = value is not None and low <= value <= high
            row[name] = float(value) if ok else np.nan
        rows.append(row)

    frame = pd.DataFrame(rows)
    if frame.empty:
        return frame
    frame["is_anomaly"] = frame["label_anomaly"].notna()
    frame = frame.sort_values(["device_id", "timestamp"], kind="stable").reset_index(drop=True)
    return frame


def zscore_detector(
    frame: pd.DataFrame, window: int = 60, threshold: float = 3.0, min_periods: int = 10
) -> pd.DataFrame:
    """z-score glissant par appareil et par grandeur.

    La référence (moyenne, écart-type) porte sur les `window` mesures PRÉCÉDENTES
    (la mesure courante est exclue, sinon elle masquerait sa propre anomalie).
    À 1 mesure/s, 60 mesures = la fenêtre de 60 s du sujet.
    Renvoie un DataFrame avec `score` (|z| max sur les 3 grandeurs) et `flag`.
    """
    zs = {}
    for name in MEASURES:
        past = frame.groupby("device_id")[name].transform(lambda s: s.shift(1))
        grouped = past.groupby(frame["device_id"])
        mean = grouped.transform(lambda s: s.rolling(window, min_periods=min_periods).mean())
        std = grouped.transform(lambda s: s.rolling(window, min_periods=min_periods).std())
        zs[name] = (frame[name] - mean) / std.clip(lower=MIN_STD[name])
    score = pd.DataFrame(zs).abs().max(axis=1, skipna=True)
    return pd.DataFrame({"score": score, "flag": score > threshold}, index=frame.index)


def _features(frame: pd.DataFrame, window: int = 60, min_periods: int = 10) -> pd.DataFrame:
    """Valeur brute + écart à la médiane glissante de l'appareil (passé seulement)."""
    cols = {}
    for name in MEASURES:
        cols[name] = frame[name]
        past = frame.groupby("device_id")[name].transform(lambda s: s.shift(1))
        median = past.groupby(frame["device_id"]).transform(
            lambda s: s.rolling(window, min_periods=min_periods).median()
        )
        cols[f"{name}_dev"] = frame[name] - median
    return pd.DataFrame(cols)


def isolation_forest_detector(
    frame: pd.DataFrame,
    train_mask: pd.Series,
    contamination: float = 0.05,
    seed: int = 42,
    window: int = 60,
) -> pd.DataFrame:
    """Isolation Forest entraîné sur `train_mask` (sans les étiquettes), appliqué à tout.

    `contamination` est un a priori sur la part d'anomalies : c'est un choix du
    concepteur (il fixe le seuil), pas une information tirée des labels.
    Renvoie `score` (plus grand = plus anormal) et `flag`.
    """
    features = _features(frame, window=window)
    fill = features[train_mask].median()
    features = features.fillna(fill).fillna(0.0)
    model = IsolationForest(n_estimators=200, contamination=contamination, random_state=seed)
    model.fit(features[train_mask])
    score = pd.Series(-model.score_samples(features), index=frame.index)
    flag = pd.Series(model.predict(features) == -1, index=frame.index)
    return pd.DataFrame({"score": score, "flag": flag})
