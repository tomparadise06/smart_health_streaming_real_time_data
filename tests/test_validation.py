"""Tests de streaming/validation.py (contrat v1.0)."""
import copy

import pytest

from streaming.validation import validate

# Message d'exemple tiré du document « Flux de données » (event_id complété).
VALID = {
    "schema_version": "1.0",
    "event_id": "3f2b8c1e-5d4a-4f6b-9a7c-1e2d3c4b5a69",
    "device_id": "esp32-02",
    "seq": 42,
    "timestamp_utc": "2026-12-10T12:45:03.120Z",
    "heart_rate_bpm": 73.4,
    "spo2_pct": 97.8,
    "temperature_c": 36.79,
    "source": "synthetic",
    "quality_flag": "ok",
    "label_anomaly": None,
}


def make(**overrides):
    message = copy.deepcopy(VALID)
    message.update(overrides)
    return message


# --- Messages valides -------------------------------------------------------

def test_message_valide():
    result = validate(make())
    assert result.contract_ok
    assert result.quality_flag == "ok"
    assert result.reasons == ()


def test_pic_cardiaque_reste_ok():
    # Une anomalie plausible n'est PAS suspecte : c'est le rôle du détecteur (M5).
    result = validate(make(heart_rate_bpm=185, label_anomaly="tachycardia_spike"))
    assert result.quality_flag == "ok"


def test_champ_supplementaire_ignore():
    # Ex. l'heure d'ingestion ajoutée par le pont MQTT -> Kafka.
    assert validate(make(ingested_at_utc="2026-12-10T12:45:03.500Z")).quality_flag == "ok"


def test_flag_annonce_par_esp32_non_cru():
    # Le flag est recalculé : un ESP32 qui dit « ok » avec un bpm absurde est suspect.
    result = validate(make(quality_flag="ok", heart_rate_bpm=400))
    assert result.quality_flag == "suspect"


def test_label_anomaly_sans_effet_sur_la_validation():
    assert validate(make(label_anomaly="fever")).quality_flag == "ok"


@pytest.mark.parametrize(
    "name,value",
    [
        ("heart_rate_bpm", 30), ("heart_rate_bpm", 220),
        ("spo2_pct", 70), ("spo2_pct", 100),
        ("temperature_c", 30.0), ("temperature_c", 43.0),
    ],
)
def test_bornes_incluses(name, value):
    assert validate(make(**{name: value})).quality_flag == "ok"


def test_entiers_acceptes_pour_les_mesures():
    assert validate(make(heart_rate_bpm=72, spo2_pct=98)).quality_flag == "ok"


# --- Valeurs manquantes -----------------------------------------------------

@pytest.mark.parametrize("name", ["heart_rate_bpm", "spo2_pct", "temperature_c"])
def test_une_mesure_nulle_donne_missing(name):
    result = validate(make(**{name: None}))
    assert result.contract_ok
    assert result.quality_flag == "missing"
    assert name in result.reasons[0]


def test_toutes_mesures_nulles():
    result = validate(make(heart_rate_bpm=None, spo2_pct=None, temperature_c=None))
    assert result.quality_flag == "missing"
    assert len(result.reasons) == 3


# --- Valeurs suspectes ------------------------------------------------------

@pytest.mark.parametrize(
    "name,value",
    [
        ("heart_rate_bpm", 29), ("heart_rate_bpm", 400),
        ("spo2_pct", 69), ("spo2_pct", 105),
        ("temperature_c", 25.0), ("temperature_c", 50.0),
        ("heart_rate_bpm", float("nan")), ("temperature_c", float("inf")),
    ],
)
def test_hors_plage_donne_suspect(name, value):
    result = validate(make(**{name: value}))
    assert result.contract_ok
    assert result.quality_flag == "suspect"


def test_suspect_l_emporte_sur_missing():
    result = validate(make(heart_rate_bpm=400, spo2_pct=None))
    assert result.quality_flag == "suspect"
    assert len(result.reasons) == 2


# --- Contrat violé ----------------------------------------------------------

@pytest.mark.parametrize("name", [
    "schema_version", "event_id", "device_id", "seq", "timestamp_utc",
    "heart_rate_bpm", "spo2_pct", "temperature_c", "source",
    "quality_flag", "label_anomaly",
])
def test_champ_absent(name):
    message = make()
    del message[name]
    result = validate(message)
    assert not result.contract_ok
    assert result.quality_flag is None
    assert name in result.reasons[0]


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema_version": "2.0"},
        {"event_id": "pas-un-uuid"},
        {"event_id": 12345},
        {"device_id": ""},
        {"device_id": 7},
        {"seq": -1},
        {"seq": "42"},
        {"seq": True},
        {"seq": 1.5},
        {"timestamp_utc": "2026-12-10T12:45:03"},   # sans fuseau
        {"timestamp_utc": "hier soir"},
        {"timestamp_utc": 1765370703},
        {"heart_rate_bpm": "72"},
        {"spo2_pct": True},
        {"temperature_c": [36.5]},
        {"source": "real"},
        {"quality_flag": "great"},
        {"label_anomaly": 3},
    ],
)
def test_contrat_viole(overrides):
    result = validate(make(**overrides))
    assert not result.contract_ok
    assert result.quality_flag is None
    assert result.reasons


@pytest.mark.parametrize("bad", [None, "texte", 42, [], [VALID]])
def test_message_pas_un_objet(bad):
    result = validate(bad)
    assert not result.contract_ok
    assert result.quality_flag is None


def test_horodatage_avec_decalage_horaire_accepte():
    assert validate(make(timestamp_utc="2026-12-10T13:45:03+01:00")).contract_ok


def test_toutes_les_erreurs_sont_remontees():
    result = validate(make(seq=-1, source="real"))
    assert len(result.reasons) == 2


# --- parse_timestamp_utc (réutilisé par la fenêtre glissante) -----------------

def test_parse_timestamp_utc_valide():
    from datetime import timedelta

    from streaming.validation import parse_timestamp_utc

    parsed = parse_timestamp_utc("2026-12-10T12:45:03.120Z")
    assert parsed.utcoffset() == timedelta(0)
    assert parsed.microsecond == 120000


@pytest.mark.parametrize("bad", ["2026-12-10T12:45:03", "n'importe quoi", None, 42])
def test_parse_timestamp_utc_invalide(bad):
    from streaming.validation import parse_timestamp_utc

    assert parse_timestamp_utc(bad) is None
