#!/usr/bin/env python3
"""
Smart Health Streaming – M3 : déduplication applicative  health.raw -> health.clean / health.alerts

Pour chaque message de health.raw :
  1. JSON lisible ?                         sinon -> alerte technique
  2. champs obligatoires du contrat v1.0 ?  sinon -> alerte technique
  3. event_id DÉJÀ VU ?                     oui   -> doublon supprimé (compté)
  4. sinon -> publié UNE seule fois dans health.clean (clé = device_id)
Les valeurs hors plage physique déclenchent aussi une alerte technique (health.alerts).

Fiabilité : les offsets Kafka ne sont validés qu'APRÈS publication -> en cas d'arrêt,
le programme reprend là où il s'était arrêté. Au démarrage, il relit les event_id déjà
présents dans health.clean pour ne pas republier un message après un redémarrage.

Lancement :  ~/venv/bin/python nettoyage.py
"""
import argparse
import json
import signal
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

REQUIRED = ("schema_version", "event_id", "device_id", "timestamp_utc", "heart_rate_bpm",
            "spo2_pct", "temperature_c", "source", "quality_flag")
PLAUSIBLE = {"heart_rate_bpm": (25, 230), "spo2_pct": (50, 100), "temperature_c": (30, 43)}  # limites capteur


class Dedup:
    """Mémoire bornée des event_id déjà vus (les plus anciens sont oubliés)."""

    def __init__(self, capacity=200_000):
        self.capacity, self.seen = capacity, OrderedDict()

    def add(self, event_id):
        """Retourne True si l'event_id est NOUVEAU, False si c'est un doublon."""
        if event_id in self.seen:
            self.seen.move_to_end(event_id)
            return False
        self.seen[event_id] = None
        if len(self.seen) > self.capacity:
            self.seen.popitem(last=False)
        return True


def check(raw: bytes):
    """Retourne (event, problèmes). event=None si le message est inutilisable."""
    try:
        ev = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, ["json_invalide"]
    if not isinstance(ev, dict):
        return None, ["json_invalide"]
    missing = [k for k in REQUIRED if k not in ev]
    if missing:
        return None, [f"champ_manquant:{m}" for m in missing]
    problems = []
    for k, (lo, hi) in PLAUSIBLE.items():
        v = ev.get(k)
        if v is not None and not (isinstance(v, (int, float)) and lo <= v <= hi):
            problems.append(f"hors_plage:{k}={v}")
    return ev, problems


def alert(producer, topic, device, event_id, problems):
    a = {"alert_id": str(uuid.uuid4()), "kind": "technical", "device_id": device, "event_id": event_id,
         "alert_ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
         "problems": problems, "message": "Problème de qualité de donnée (pas un diagnostic)"}
    producer.produce(topic, key=device, value=json.dumps(a))


def preload(bootstrap, topic, dedup):
    """Relit health.clean pour retrouver les event_id déjà publiés (reprise sans doublon)."""
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"preload-{uuid.uuid4()}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    md = c.list_topics(topic, timeout=10).topics.get(topic)
    if md is None or not md.partitions:
        c.close()
        return 0
    parts = [TopicPartition(topic, p, 0) for p in md.partitions]
    ends = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in md.partitions}
    c.assign(parts)
    n, done = 0, {p for p, hi in ends.items() if hi == 0}
    while len(done) < len(parts):
        msgs = c.consume(500, timeout=2)
        if not msgs:
            break
        for m in msgs:
            if m.error():
                continue
            try:
                dedup.add(json.loads(m.value())["event_id"])
                n += 1
            except Exception:
                pass
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    return n


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kafka", default="localhost:9092")
    p.add_argument("--raw", default="health.raw")
    p.add_argument("--clean", default="health.clean")
    p.add_argument("--alerts", default="health.alerts")
    a = p.parse_args()

    running = [True]
    signal.signal(signal.SIGINT, lambda *_: running.__setitem__(0, False))
    signal.signal(signal.SIGTERM, lambda *_: running.__setitem__(0, False))

    dedup = Dedup()
    print(f"[reprise] {preload(a.kafka, a.clean, dedup)} event_id déjà présents dans {a.clean}")

    consumer = Consumer({"bootstrap.servers": a.kafka, "group.id": "health-nettoyage",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": a.kafka, "enable.idempotence": True, "acks": "all"})
    consumer.subscribe([a.raw])
    stats = {"lus": 0, "publies_clean": 0, "doublons_supprimes": 0, "alertes": 0}
    print(f"=== Nettoyage {a.raw} -> {a.clean} / {a.alerts} – Ctrl+C pour arrêter ===")
    last = time.monotonic()

    while running[0]:
        msgs = consumer.consume(200, timeout=0.5)
        for m in msgs:
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[KAFKA] {m.error()}")
                continue
            stats["lus"] += 1
            ev, problems = check(m.value())
            device = (m.key() or b"inconnu").decode()
            if ev is None:
                alert(producer, a.alerts, device, None, problems)
                stats["alertes"] += 1
                continue
            if not dedup.add(ev["event_id"]):
                stats["doublons_supprimes"] += 1
                print(f"[doublon supprimé] {ev['device_id']} seq={ev.get('seq')} event_id={ev['event_id']}")
                continue
            if problems:
                alert(producer, a.alerts, ev["device_id"], ev["event_id"], problems)
                stats["alertes"] += 1
            producer.produce(a.clean, key=ev["device_id"], value=json.dumps(ev))
            stats["publies_clean"] += 1
        if msgs:
            producer.flush(10)                        # d'abord écrire dans clean/alerts...
            consumer.commit(asynchronous=False)       # ...puis valider la lecture de raw
        if time.monotonic() - last > 10:
            print(f"[stats] {stats}")
            last = time.monotonic()

    producer.flush(10)
    consumer.close()
    print(f"[stats finales] {stats}")


if __name__ == "__main__":
    main()
