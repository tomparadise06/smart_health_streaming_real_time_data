"""Tests de streaming/pipeline.py (le coeur du consommateur, sans Kafka)."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from ml.generator import generate, iso_utc
from streaming.pipeline import TOPIC_ALERTS, TOPIC_CLEAN, Pipeline
from streaming.validation import parse_timestamp_utc

NO_NOISE = dict(null_rate=0, suspect_rate=0, duplicate_rate=0, loss_rate=0, disorder_rate=0)
T0 = datetime(2026, 12, 10, 8, 0, 0, tzinfo=timezone.utc)


def base_messages(n=60, device="esp32-01"):
    return [m for m in generate(seed=1, duration_s=n, anomaly_rate=0, **NO_NOISE) if m["device_id"] == device]


def at(message, seconds=0.0):
    """Heure d'arrivée = heure de l'événement + `seconds`."""
    return parse_timestamp_utc(message["timestamp_utc"]) + timedelta(seconds=seconds)


def topics(outputs):
    return [o.topic for o in outputs]


def of_kind(outputs, kind):
    return [o for o in outputs if o.value.get("kind") == kind]


# --- Cas simples ------------------------------------------------------------

def test_message_valide_produit_un_evenement_propre():
    pipe = Pipeline()
    message = base_messages()[0]
    outputs = pipe.process(message, at(message))
    assert topics(outputs) == [TOPIC_CLEAN]
    clean = outputs[0]
    assert clean.key == "esp32-01"
    assert clean.value["event_id"] == message["event_id"]
    assert clean.value["window_60s"]["n_messages"] == 1
    assert clean.value["ingest_delay_s"] == pytest.approx(0, abs=1e-6)


def test_moyenne_glissante_dans_l_evenement_propre():
    pipe = Pipeline()
    last = None
    for message in base_messages(30):
        last = pipe.process(message, at(message))[-1]
    window = last.value["window_60s"]
    assert window["n_messages"] == 30
    assert window["heart_rate_bpm"]["count"] == 30
    assert 55 <= window["heart_rate_bpm"]["mean"] <= 90


def test_message_invalide_alerte_technique_et_pas_d_evenement_propre():
    pipe = Pipeline()
    message = dict(base_messages()[0], event_id="pas-un-uuid")
    outputs = pipe.process(message, at(base_messages()[0]))
    assert topics(outputs) == [TOPIC_ALERTS]
    assert outputs[0].value["kind"] == "invalid_message"
    assert pipe.metrics.invalid == 1 and pipe.metrics.processed == 0


def test_message_qui_n_est_meme_pas_un_dict():
    outputs = Pipeline().process("n'importe quoi")
    assert outputs[0].value["kind"] == "invalid_message"
    assert outputs[0].key == "unknown"


def test_doublon_ignore_et_compte():
    pipe = Pipeline()
    message = base_messages()[0]
    assert pipe.process(message, at(message))
    assert pipe.process(dict(message), at(message)) == []
    assert pipe.metrics.duplicates == 1 and pipe.metrics.processed == 1


def test_valeur_invraisemblable_masquee_et_flag_suspect():
    pipe = Pipeline()
    message = dict(base_messages()[0], heart_rate_bpm=300)
    clean = pipe.process(message, at(message))[0].value
    assert clean["heart_rate_bpm"] is None
    assert clean["quality_flag"] == "suspect"
    assert clean["spo2_pct"] == message["spo2_pct"]


def test_ingest_time_sans_fuseau_refuse():
    message = base_messages()[0]
    with pytest.raises(ValueError):
        Pipeline().process(message, datetime(2026, 12, 10, 8, 0, 0))


def test_sans_ingest_time_pas_de_controle_d_horloge():
    message = base_messages()[0]
    outputs = Pipeline().process(message)
    assert topics(outputs) == [TOPIC_CLEAN]
    assert "ingest_time" not in outputs[0].value


# --- Séquence ---------------------------------------------------------------

def test_trou_de_sequence_alerte_et_perte_comptee():
    pipe = Pipeline()
    messages = base_messages(10)
    for message in messages[:3] + messages[6:8]:   # seq 3,4,5 manquent
        outputs = pipe.process(message, at(message))
    gaps = of_kind(pipe.process(messages[8], at(messages[8])), "seq_gap")
    assert gaps == []                              # pas de nouveau trou
    assert pipe.metrics.seq_gaps == 1
    assert pipe.snapshot()["lost_messages"] == 3


def test_alerte_trou_contient_les_numeros():
    pipe = Pipeline()
    messages = base_messages(10)
    pipe.process(messages[0], at(messages[0]))
    outputs = pipe.process(messages[4], at(messages[4]))
    alert = of_kind(outputs, "seq_gap")[0].value
    assert (alert["expected"], alert["got"], alert["missing"]) == (1, 4, 3)


def test_message_en_retard_retire_la_perte():
    pipe = Pipeline()
    messages = base_messages(10)
    pipe.process(messages[0], at(messages[0]))
    pipe.process(messages[2], at(messages[2]))     # seq 1 apparemment perdu
    assert pipe.snapshot()["lost_messages"] == 1
    pipe.process(messages[1], at(messages[1]))     # il arrive finalement
    snap = pipe.snapshot()
    assert snap["lost_messages"] == 0 and snap["recovered_late"] == 1 and snap["out_of_order"] == 1


def test_sequences_independantes_par_appareil():
    pipe = Pipeline()
    stream = [m for m in generate(seed=1, duration_s=20, **NO_NOISE)]
    for message in stream:
        pipe.process(message, at(message))
    assert pipe.metrics.seq_gaps == 0


# --- Horloge ----------------------------------------------------------------

def test_derive_d_horloge_alertee():
    pipe = Pipeline(drift_threshold_s=5)
    message = base_messages()[0]
    outputs = pipe.process(message, at(message, 30))
    alert = of_kind(outputs, "clock_drift")[0].value
    assert alert["drift_s"] == pytest.approx(30)
    assert TOPIC_CLEAN in topics(outputs)          # le message reste traité
    assert pipe.metrics.clock_drift == 1


def test_petite_latence_pas_d_alerte():
    pipe = Pipeline(drift_threshold_s=5)
    message = base_messages()[0]
    assert of_kind(pipe.process(message, at(message, 0.4)), "clock_drift") == []


def test_horloge_en_avance_aussi_detectee():
    message = base_messages()[0]
    assert of_kind(Pipeline().process(message, at(message, -30)), "clock_drift")


# --- Anomalies --------------------------------------------------------------

def spike_after_warmup():
    pipe = Pipeline()
    messages = base_messages(40)
    for message in messages:
        pipe.process(message, at(message))
    last = messages[-1]
    spike = dict(
        last,
        event_id=str(uuid.uuid4()),
        seq=last["seq"] + 1,
        timestamp_utc=iso_utc(parse_timestamp_utc(last["timestamp_utc"]) + timedelta(seconds=1)),
        heart_rate_bpm=165.0,
        label_anomaly="tachycardia_spike",
    )
    return pipe, spike


def test_pic_declenche_une_alerte_d_anomalie():
    pipe, spike = spike_after_warmup()
    before = pipe.metrics.anomaly_messages     # une fausse alerte peut déjà exister (bruit normal)
    outputs = pipe.process(spike, at(spike))
    assert topics(outputs) == [TOPIC_CLEAN, TOPIC_ALERTS]
    alert = outputs[1].value
    assert alert["alert_type"] == "anomaly" and alert["method"] == "zscore"
    assert alert["measures"][0]["measure"] == "heart_rate_bpm"
    assert pipe.metrics.anomaly_messages == before + 1


def test_l_alerte_ne_fuite_pas_la_verite_terrain():
    pipe, spike = spike_after_warmup()
    outputs = pipe.process(spike, at(spike))
    assert "label_anomaly" not in outputs[1].value
    assert outputs[0].value["label_anomaly"] == "tachycardia_spike"   # gardé pour l'évaluation


def test_la_detection_ignore_la_verite_terrain():
    pipe, spike = spike_after_warmup()
    other, spike2 = spike_after_warmup()
    spike2["label_anomaly"] = None
    assert pipe.process(spike, at(spike))[1].value["measures"] == \
        other.process(spike2, at(spike2))[1].value["measures"]


def test_signal_normal_peu_d_alertes():
    pipe = Pipeline()
    for message in base_messages(300):
        pipe.process(message, at(message))
    assert pipe.metrics.anomaly_messages / pipe.metrics.processed < 0.03


# --- Flux complet -----------------------------------------------------------

def run(messages):
    pipe = Pipeline()
    for message in messages:
        pipe.process(message, at(message, 0.2))
    return pipe


def test_flux_complet_compte_les_doublons():
    messages = generate(seed=42, duration_s=900)
    pipe = run(messages)
    assert pipe.metrics.duplicates == len(messages) - len({m["event_id"] for m in messages})
    assert pipe.metrics.invalid == 0
    assert pipe.metrics.processed == len({m["event_id"] for m in messages})


def test_flux_avec_pertes_le_nombre_de_pertes_est_exact():
    messages = generate(seed=3, duration_s=900, **{**NO_NOISE, "loss_rate": 0.02})
    pipe = run(messages)
    expected = 0
    for device in {m["device_id"] for m in messages}:
        seqs = {m["seq"] for m in messages if m["device_id"] == device}
        expected += max(seqs) + 1 - len(seqs)
    assert pipe.snapshot()["lost_messages"] == expected > 0


def test_flux_en_desordre_pas_de_perte_reelle():
    messages = generate(seed=3, duration_s=900, **{**NO_NOISE, "disorder_rate": 0.05})
    snap = run(messages).snapshot()
    assert snap["lost_messages"] == 0
    assert snap["out_of_order"] > 0 and snap["recovered_late"] == snap["out_of_order"]


def test_snapshot_contient_les_compteurs_m8():
    snap = Pipeline().snapshot()
    for key in ("received", "duplicates", "lost_messages", "clock_drift", "processed", "duplicate_rate"):
        assert key in snap
