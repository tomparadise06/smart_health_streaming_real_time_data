"""Tests de ml/online.py : le z-score en ligne doit donner les mêmes scores que la version tableau."""
import numpy as np
import pytest

from ml.detectors import to_frame, zscore_detector
from ml.generator import generate
from ml.online import Detection, OnlineZScore
from streaming.validation import PLAUSIBLE_RANGES


def masked(message):
    values = {}
    for name, (low, high) in PLAUSIBLE_RANGES.items():
        v = message[name]
        values[name] = v if v is not None and low <= v <= high else None
    return values


def test_meme_resultat_que_la_version_tableau():
    # Flux avec valeurs manquantes et invraisemblables, sans doublon ni désordre.
    messages = generate(seed=42, duration_s=1200, duplicate_rate=0, disorder_rate=0)
    frame = to_frame(messages)
    batch = zscore_detector(frame)

    online = OnlineZScore()
    scores = {}
    flags = {}
    for message in messages:   # ordre d'arrivée = ordre temporel par appareil ici
        detection = online.update(message["device_id"], masked(message))
        scores[message["event_id"]] = np.nan if detection.score is None else detection.score
        flags[message["event_id"]] = detection.is_anomaly

    online_scores = frame["event_id"].map(scores).to_numpy(dtype=float)
    batch_scores = batch["score"].to_numpy(dtype=float)
    np.testing.assert_allclose(online_scores, batch_scores, atol=1e-6, equal_nan=True)
    assert (frame["event_id"].map(flags).to_numpy() == batch["flag"].to_numpy()).all()


def test_pas_assez_d_historique():
    online = OnlineZScore(min_periods=10)
    for _ in range(9):
        detection = online.update("d", {"heart_rate_bpm": 70.0, "spo2_pct": 97.0, "temperature_c": 36.6})
    assert detection.score is None and not detection.is_anomaly


def test_pic_detecte_apres_echauffement():
    online = OnlineZScore()
    for i in range(30):
        online.update("d", {"heart_rate_bpm": 70.0 + (i % 3), "spo2_pct": 97.0, "temperature_c": 36.6})
    detection = online.update("d", {"heart_rate_bpm": 160.0, "spo2_pct": 97.0, "temperature_c": 36.6})
    assert detection.is_anomaly
    assert detection.flagged[0][0] == "heart_rate_bpm"


def test_appareils_independants():
    online = OnlineZScore()
    for i in range(30):
        online.update("a", {"heart_rate_bpm": 70.0 + (i % 3), "spo2_pct": 97.0, "temperature_c": 36.6})
        online.update("b", {"heart_rate_bpm": 120.0 + (i % 3), "spo2_pct": 97.0, "temperature_c": 36.6})
    assert not online.update("b", {"heart_rate_bpm": 121.0, "spo2_pct": 97.0, "temperature_c": 36.6}).is_anomaly


def test_valeur_absente_ne_declenche_rien():
    online = OnlineZScore()
    for i in range(30):
        online.update("d", {"heart_rate_bpm": 70.0 + (i % 3), "spo2_pct": 97.0, "temperature_c": 36.6})
    detection = online.update("d", {"heart_rate_bpm": None, "spo2_pct": None, "temperature_c": None})
    assert not detection.is_anomaly


def test_detection_est_un_dataclass_immuable():
    with pytest.raises(Exception):
        Detection(score=1.0, flagged=()).score = 2.0


@pytest.mark.parametrize("kwargs", [{"window": 1}, {"min_periods": 1}, {"min_periods": 100}, {"threshold": 0}])
def test_parametres_invalides(kwargs):
    with pytest.raises(ValueError):
        OnlineZScore(**kwargs)
