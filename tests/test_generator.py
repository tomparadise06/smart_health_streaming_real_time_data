"""Tests de ml/generator.py."""
import json
from datetime import timedelta

import pytest

from ml.generator import DEFAULT_START, generate, main, summarize, write_jsonl
from streaming.validation import parse_timestamp_utc, validate

NO_NOISE = dict(null_rate=0, suspect_rate=0, duplicate_rate=0, loss_rate=0, disorder_rate=0)


@pytest.fixture(scope="module")
def stream():
    return generate(seed=42, duration_s=3600)


def unique(messages):
    return list({m["event_id"]: m for m in messages}.values())


# --- Reproductibilité -------------------------------------------------------

def test_meme_graine_meme_flux():
    assert generate(seed=1, duration_s=300) == generate(seed=1, duration_s=300)


def test_graines_differentes_flux_differents():
    assert generate(seed=1, duration_s=300) != generate(seed=2, duration_s=300)


# --- Contrat ----------------------------------------------------------------

def test_tous_les_messages_respectent_le_contrat(stream):
    assert all(validate(m).contract_ok for m in stream)


def test_quality_flag_coherent_avec_la_validation(stream):
    assert all(validate(m).quality_flag == m["quality_flag"] for m in stream)


def test_appareils_et_source(stream):
    assert {m["device_id"] for m in stream} == {"esp32-01", "esp32-02", "esp32-03"}
    assert {m["source"] for m in stream} == {"synthetic"}


def test_horodatages_dans_la_periode(stream):
    for m in stream:
        moment = parse_timestamp_utc(m["timestamp_utc"])
        assert DEFAULT_START - timedelta(seconds=1) <= moment <= DEFAULT_START + timedelta(seconds=3601)


def test_nombre_d_appareils_configurable():
    messages = generate(seed=1, n_devices=5, duration_s=60, **NO_NOISE)
    assert len({m["device_id"] for m in messages}) == 5


# --- Anomalies étiquetées ---------------------------------------------------

def test_taux_d_anomalies_proche_de_5_pourcent(stream):
    messages = unique(stream)
    rate = sum(1 for m in messages if m["label_anomaly"]) / len(messages)
    assert 0.03 <= rate <= 0.07


def test_les_trois_types_sont_presents(stream):
    labels = {m["label_anomaly"] for m in stream if m["label_anomaly"]}
    assert labels == {"tachycardia_spike", "desaturation", "fever"}


def test_les_anomalies_s_ecartent_vraiment_du_normal(stream):
    for m in unique(stream):
        if m["label_anomaly"] == "tachycardia_spike":
            assert m["heart_rate_bpm"] >= 105
        elif m["label_anomaly"] == "desaturation":
            assert m["spo2_pct"] <= 93
        elif m["label_anomaly"] == "fever":
            assert m["temperature_c"] >= 37.8


def test_les_anomalies_restent_plausibles(stream):
    # Une anomalie n'est pas une valeur impossible : la validation ne la rejette pas.
    labelled = [m for m in unique(stream) if m["label_anomaly"]]
    assert labelled
    assert all(m["quality_flag"] == "ok" for m in labelled)


def test_pas_d_anomalie_si_taux_nul():
    messages = generate(seed=1, duration_s=600, anomaly_rate=0, **NO_NOISE)
    assert not any(m["label_anomaly"] for m in messages)


# --- Défauts de transport ---------------------------------------------------

def test_valeurs_manquantes_et_suspectes_presentes(stream):
    flags = {m["quality_flag"] for m in stream}
    assert {"ok", "missing", "suspect"} <= flags


def test_doublons_presents(stream):
    assert len(stream) > len(unique(stream))


def test_un_doublon_est_identique_a_l_original(stream):
    seen = {}
    for m in stream:
        if m["event_id"] in seen:
            assert m == seen[m["event_id"]]
        seen[m["event_id"]] = m


def test_pas_de_defauts_si_taux_nuls():
    messages = generate(seed=1, duration_s=600, **NO_NOISE)
    assert len(messages) == len(unique(messages)) == 3 * 600
    assert all(m["quality_flag"] == "ok" for m in messages)
    for device in ("esp32-01", "esp32-02", "esp32-03"):
        seqs = [m["seq"] for m in messages if m["device_id"] == device]
        assert seqs == list(range(600))     # ni trou ni désordre


def test_messages_perdus_font_des_trous_de_seq():
    messages = generate(seed=1, duration_s=600, **{**NO_NOISE, "loss_rate": 0.05})
    seqs = sorted(m["seq"] for m in messages if m["device_id"] == "esp32-01")
    assert len(seqs) < 600
    assert any(b - a > 1 for a, b in zip(seqs, seqs[1:]))


def test_desordre_present_si_demande():
    messages = generate(seed=1, duration_s=600, **{**NO_NOISE, "disorder_rate": 0.1})
    seqs = [m["seq"] for m in messages if m["device_id"] == "esp32-01"]
    assert seqs != sorted(seqs)


def test_event_id_uniques_hors_doublons(stream):
    ids = [m["event_id"] for m in unique(stream)]
    assert len(ids) == len(set(ids))


# --- Paramètres invalides ---------------------------------------------------

@pytest.mark.parametrize(
    "kwargs",
    [
        {"n_devices": 0},
        {"duration_s": 0},
        {"period_s": -1},
        {"anomaly_rate": 1.5},
        {"null_rate": -0.1},
        {"duplicate_rate": 2},
    ],
)
def test_parametres_invalides(kwargs):
    with pytest.raises(ValueError):
        generate(**kwargs)


# --- Fichier et ligne de commande -------------------------------------------

def test_write_jsonl_aller_retour(tmp_path):
    messages = generate(seed=3, duration_s=60)
    path = write_jsonl(messages, tmp_path / "sous" / "dossier" / "data.jsonl")
    lines = path.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == messages


def test_main_ecrit_le_fichier(tmp_path, capsys):
    out = tmp_path / "synth.jsonl"
    assert main(["--seed", "7", "--duration", "120", "--out", str(out)]) == 0
    assert out.exists() and out.read_text().strip()
    assert "anomalies étiquetées" in capsys.readouterr().out


def test_summarize_mentionne_les_doublons(stream):
    assert "doublons" in summarize(stream)
