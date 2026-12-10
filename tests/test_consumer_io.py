"""Tests des parties de consumer.py et replay.py qui n'ont pas besoin de Kafka."""
import json
from datetime import datetime, timedelta, timezone

import pytest

from ml.generator import generate
from streaming.consumer import TIMESTAMP_NOT_AVAILABLE, build_parser, handle_record, ingest_time_of
from streaming.pipeline import TOPIC_ALERTS, TOPIC_CLEAN, Pipeline
from streaming.replay import prepare
from streaming.validation import parse_timestamp_utc, validate

NOW = datetime(2026, 12, 11, 9, 30, 0, tzinfo=timezone.utc)
NO_NOISE = dict(null_rate=0, suspect_rate=0, duplicate_rate=0, loss_rate=0, disorder_rate=0)


@pytest.fixture(scope="module")
def messages():
    return generate(seed=42, duration_s=60)


# --- handle_record ----------------------------------------------------------

def test_octets_valides_donnent_un_evenement_propre():
    message = generate(seed=1, duration_s=5, **NO_NOISE)[0]
    outputs = handle_record(Pipeline(), json.dumps(message).encode(), None)
    assert [o.topic for o in outputs] == [TOPIC_CLEAN]


@pytest.mark.parametrize("raw", [b"", b"pas du json", b"{", b"\xff\xfe\x00", None])
def test_octets_illisibles_alerte_technique(raw):
    pipe = Pipeline()
    outputs = handle_record(pipe, raw, None)
    assert [o.topic for o in outputs] == [TOPIC_ALERTS]
    assert outputs[0].value["kind"] == "unparseable_message"
    assert pipe.metrics.unparseable == 1 and pipe.metrics.received == 1


def test_alerte_illisible_ne_contient_pas_le_contenu():
    outputs = handle_record(Pipeline(), b"donnee-secrete-12345", None)
    assert "donnee-secrete" not in json.dumps(outputs[0].value)
    assert outputs[0].value["size_bytes"] == len(b"donnee-secrete-12345")


@pytest.mark.parametrize("raw", [b"[1, 2]", b"42", b"null", b'"texte"'])
def test_json_valide_mais_pas_un_message_donne_invalid_message(raw):
    outputs = handle_record(Pipeline(), raw, None)
    assert outputs[0].value["kind"] == "invalid_message"


# --- ingest_time_of ---------------------------------------------------------

def test_ingest_time_converti_en_utc():
    moment = ingest_time_of((1, 1_796_000_000_123))
    assert moment.tzinfo is not None
    assert moment == datetime.fromtimestamp(1_796_000_000.123, tz=timezone.utc)


@pytest.mark.parametrize("raw", [(TIMESTAMP_NOT_AVAILABLE, 123), (1, 0), (1, -5)])
def test_ingest_time_absent(raw):
    assert ingest_time_of(raw) is None


def test_parser_valeurs_par_defaut():
    args = build_parser().parse_args([])
    assert args.topic == "health.raw" and args.group == "health-consumer" and args.commit_every == 100


# --- replay.prepare ---------------------------------------------------------

def test_le_premier_message_demarre_maintenant(messages):
    items = prepare(messages, NOW)
    times = [parse_timestamp_utc(json.loads(i.payload)["timestamp_utc"]) for i in items]
    assert abs((min(times) - NOW).total_seconds()) < 0.01


def test_les_ecarts_entre_messages_sont_conserves(messages):
    shifted = [json.loads(i.payload) for i in prepare(messages, NOW)]
    for before, after in zip(messages, shifted):
        a = parse_timestamp_utc(before["timestamp_utc"])
        b = parse_timestamp_utc(after["timestamp_utc"])
        first = min(parse_timestamp_utc(m["timestamp_utc"]) for m in messages)
        assert (b - NOW).total_seconds() == pytest.approx((a - first).total_seconds(), abs=0.002)


def test_cle_kafka_est_le_device_id(messages):
    for item, message in zip(prepare(messages, NOW), messages):
        assert item.key == message["device_id"]


def test_le_contenu_hors_horodatage_est_inchange(messages):
    for item, message in zip(prepare(messages, NOW), messages):
        sent = json.loads(item.payload)
        assert {k: v for k, v in sent.items() if k != "timestamp_utc"} == \
               {k: v for k, v in message.items() if k != "timestamp_utc"}


def test_messages_rejoues_restent_valides(messages):
    for item in prepare(generate(seed=1, duration_s=30, **NO_NOISE), NOW):
        assert validate(json.loads(item.payload)).contract_ok


def test_vitesse_divise_les_delais(messages):
    real = prepare(messages, NOW, speed=1)
    fast = prepare(messages, NOW, speed=60)
    assert max(i.send_after_s for i in fast) == pytest.approx(max(i.send_after_s for i in real) / 60)


def test_vitesse_zero_envoie_tout_de_suite(messages):
    assert {i.send_after_s for i in prepare(messages, NOW, speed=0)} == {0.0}


def test_vitesse_negative_refusee(messages):
    with pytest.raises(ValueError):
        prepare(messages, NOW, speed=-1)


def test_horodatage_illisible_ne_plante_pas():
    bad = dict(generate(seed=1, duration_s=5, **NO_NOISE)[0], timestamp_utc="hier")
    items = prepare([bad], NOW)
    assert json.loads(items[0].payload)["timestamp_utc"] == "hier"


def test_rejeu_temps_reel_pas_de_derive_d_horloge(messages):
    # En temps réel, l'arrivée = l'événement décalé : le consommateur ne doit voir aucune dérive.
    pipe = Pipeline()
    for item in prepare(messages, NOW, speed=1):
        message = json.loads(item.payload)
        arrival = NOW + timedelta(seconds=item.send_after_s)
        pipe.process(message, arrival)
    assert pipe.metrics.clock_drift == 0
