"""Tests de ml/detectors.py et ml/evaluate.py."""
import numpy as np
import pandas as pd
import pytest

from ml.detectors import isolation_forest_detector, to_frame, zscore_detector
from ml.evaluate import evaluate, format_report, main, metrics, recall_by_type, split_by_time
from ml.generator import generate

NO_NOISE = dict(null_rate=0, suspect_rate=0, duplicate_rate=0, loss_rate=0, disorder_rate=0)


@pytest.fixture(scope="module")
def messages():
    return generate(seed=42, duration_s=1800)


@pytest.fixture(scope="module")
def frame(messages):
    return to_frame(messages)


# --- to_frame ---------------------------------------------------------------

def test_doublons_retires(messages, frame):
    assert frame["event_id"].is_unique
    assert len(frame) == len({m["event_id"] for m in messages})


def test_messages_hors_contrat_retires():
    good = generate(seed=1, duration_s=30, **NO_NOISE)
    bad = dict(good[0], event_id="pas-un-uuid")
    assert len(to_frame(good + [bad])) == len(good)


def test_valeur_invraisemblable_ou_manquante_devient_nan(frame):
    assert frame[["heart_rate_bpm", "spo2_pct", "temperature_c"]].isna().any().any()
    assert frame["heart_rate_bpm"].dropna().between(30, 220).all()
    assert frame["spo2_pct"].dropna().between(70, 100).all()


def test_trie_par_appareil_puis_temps(frame):
    for _, group in frame.groupby("device_id"):
        assert group["timestamp"].is_monotonic_increasing


def test_is_anomaly_vient_de_l_etiquette(frame):
    assert (frame["is_anomaly"] == frame["label_anomaly"].notna()).all()


# --- z-score ----------------------------------------------------------------

def _series_frame(values):
    return pd.DataFrame({
        "device_id": "d",
        "heart_rate_bpm": values,
        "spo2_pct": 97.0,
        "temperature_c": 36.6,
    })


def test_zscore_detecte_un_pic_evident():
    rng = np.random.default_rng(0)
    values = list(70 + rng.normal(0, 1.5, 200))
    values[150] = 160.0
    result = zscore_detector(_series_frame(values))
    assert result["flag"].iloc[150]


def test_zscore_ne_flague_pas_le_bruit_normal():
    rng = np.random.default_rng(0)
    values = 70 + rng.normal(0, 1.5, 500)
    result = zscore_detector(_series_frame(values))
    assert result["flag"].mean() < 0.02


def test_zscore_attend_assez_d_historique():
    values = [70.0] * 5 + [200.0]
    result = zscore_detector(_series_frame(values), min_periods=10)
    assert not result["flag"].any()


def test_zscore_ignore_les_nan():
    values = [70.0] * 100
    values[50] = np.nan
    result = zscore_detector(_series_frame(values))
    assert not result["flag"].iloc[50]


def test_zscore_une_mesure_courante_ne_masque_pas_son_anomalie():
    # Référence calculée sur le passé seulement : le pic n'entre pas dans sa propre moyenne.
    values = [70.0 + (i % 3) * 0.5 for i in range(100)] + [120.0]
    assert zscore_detector(_series_frame(values))["flag"].iloc[-1]


def test_zscore_seuil_plus_haut_flague_moins(frame):
    low = zscore_detector(frame, threshold=2.0)["flag"].sum()
    high = zscore_detector(frame, threshold=5.0)["flag"].sum()
    assert high < low


def test_zscore_par_appareil_independants():
    a = _series_frame(list(70 + np.random.default_rng(1).normal(0, 1.5, 100)))
    b = _series_frame(list(120 + np.random.default_rng(2).normal(0, 1.5, 100)))
    b["device_id"] = "e"
    both = pd.concat([a, b], ignore_index=True)
    assert zscore_detector(both)["flag"].mean() < 0.03


# --- Isolation Forest -------------------------------------------------------

def test_isolation_forest_reproductible(frame):
    train = split_by_time(frame)
    first = isolation_forest_detector(frame, train, seed=3)
    second = isolation_forest_detector(frame, train, seed=3)
    pd.testing.assert_frame_equal(first, second)


def test_isolation_forest_flague_environ_la_contamination(frame):
    train = split_by_time(frame)
    result = isolation_forest_detector(frame, train, contamination=0.05)
    assert 0.02 <= result["flag"].mean() <= 0.10


def test_isolation_forest_score_plus_haut_pour_les_anomalies(frame):
    train = split_by_time(frame)
    result = isolation_forest_detector(frame, train)
    assert result["score"][frame["is_anomaly"]].mean() > result["score"][~frame["is_anomaly"]].mean()


def test_isolation_forest_n_utilise_pas_les_etiquettes(frame):
    train = split_by_time(frame)
    scrambled = frame.copy()
    scrambled["label_anomaly"] = None
    scrambled["is_anomaly"] = False
    pd.testing.assert_frame_equal(
        isolation_forest_detector(frame, train, seed=1),
        isolation_forest_detector(scrambled, train, seed=1),
    )


def test_zscore_n_utilise_pas_les_etiquettes(frame):
    scrambled = frame.copy()
    scrambled["label_anomaly"] = None
    scrambled["is_anomaly"] = False
    pd.testing.assert_frame_equal(zscore_detector(frame), zscore_detector(scrambled))


# --- Évaluation -------------------------------------------------------------

def test_metrics_cas_simple():
    truth = pd.Series([True, True, False, False, False])
    predicted = pd.Series([True, False, True, False, False])
    m = metrics(truth, predicted)
    assert (m["tp"], m["fp"], m["fn"], m["tn"]) == (1, 1, 1, 2)
    assert m["precision"] == 0.5 and m["recall"] == 0.5 and m["f1"] == 0.5
    assert m["false_positive_rate"] == pytest.approx(1 / 3)


def test_metrics_sans_prediction_positive():
    m = metrics(pd.Series([True, False]), pd.Series([False, False]))
    assert m["precision"] == 0.0 and m["recall"] == 0.0 and m["f1"] == 0.0


def test_metrics_parfait():
    truth = pd.Series([True, False, True])
    assert metrics(truth, truth)["f1"] == 1.0


def test_split_temporel_train_avant_test(frame):
    train = split_by_time(frame, 0.7)
    assert frame.loc[train, "timestamp"].max() <= frame.loc[~train, "timestamp"].min()
    assert 0.65 <= train.mean() <= 0.75


@pytest.mark.parametrize("fraction", [0, 1, -0.2, 1.5])
def test_split_fraction_invalide(frame, fraction):
    with pytest.raises(ValueError):
        split_by_time(frame, fraction)


def test_recall_by_type():
    frame = pd.DataFrame({
        "is_anomaly": [True, True, True, False],
        "label_anomaly": ["fever", "fever", "desaturation", None],
    })
    predicted = pd.Series([True, False, True, False])
    assert recall_by_type(frame, predicted) == {"desaturation": 1.0, "fever": 0.5}


def test_evaluate_isolation_forest_bat_le_hasard(messages):
    report = evaluate(messages)
    assert report["n_anomalies_test"] > 0
    assert report["isolation_forest"]["f1"] > 0.6
    assert report["zscore"]["f1"] > 0.3
    assert set(report["zscore"]["recall_by_type"]) == {"desaturation", "fever", "tachycardia_spike"}


def test_evaluate_reproductible(messages):
    assert evaluate(messages, seed=5) == evaluate(messages, seed=5)


def test_format_report_contient_les_deux_methodes(messages):
    text = format_report(evaluate(messages))
    assert "z-score" in text and "Isolation Forest" in text and "Rappel par type" in text


def test_main_affiche_le_tableau(capsys):
    assert main(["--seed", "3", "--duration", "900"]) == 0
    assert "Précision" in capsys.readouterr().out
