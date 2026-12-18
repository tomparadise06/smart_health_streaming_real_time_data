#!/usr/bin/env python3
"""
Smart Health Streaming – M6 : stockage Kafka -> PostgreSQL

    health.clean  ──► table mesures
    health.alerts ──► table alertes  (alertes techniques du nettoyage + anomalies du détecteur M5)

Fiabilité :
  - INSERT ... ON CONFLICT DO NOTHING : relire deux fois un message ne crée pas de doublon ;
  - d'abord COMMIT en base, ENSUITE commit de l'offset Kafka : en cas de panne, Kafka renvoie
    les messages et ON CONFLICT les ignore -> ni perte, ni doublon.

Connexion : AUCUN identifiant dans le code. psycopg lit les variables d'environnement
PGHOST, PGUSER, PGDATABASE et PGPASSWORD.

Lancement :  python stockage/stockage.py
"""
import argparse
import json
import signal
import time

import psycopg
from confluent_kafka import Consumer, KafkaError
from psycopg.types.json import Jsonb

SQL_MESURE = """
INSERT INTO mesures (event_id, device_id, seq, timestamp_utc, ingest_ts,
                     hr, spo2, temp, quality_flag, etat_mesure, moyenne_60s)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""

SQL_ALERTE = """
INSERT INTO alertes (alert_id, kind, methode, device_id, event_id, timestamp_utc,
                     alert_ts, score, message, details)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (alert_id) DO NOTHING
"""


def ligne_mesure(ev):
    """Message de health.clean -> valeurs dans l'ordre des colonnes de SQL_MESURE."""
    moy = ev.get("moyenne_60s")
    return (ev["event_id"], ev["device_id"], ev.get("seq"), ev["timestamp_utc"], ev.get("ingest_ts"),
            ev.get("heart_rate_bpm"), ev.get("spo2_pct"), ev.get("temperature_c"),
            ev.get("quality_flag"), ev.get("etat_mesure"),
            Jsonb(moy) if moy is not None else None)


def ligne_alerte(a):
    """Message de health.alerts -> valeurs dans l'ordre des colonnes de SQL_ALERTE."""
    return (a["alert_id"], a.get("kind", "technical"), a.get("methode"), a.get("device_id"),
            a.get("event_id"), a.get("timestamp_utc"), a["alert_ts"], a.get("score"),
            a.get("message"), Jsonb(a))


def enregistrer(cur, topic, valeur, stats):
    """Écrit un message Kafka dans la bonne table et met à jour les statistiques."""
    try:
        obj = json.loads(valeur)
        if topic.endswith("clean"):
            cur.execute(SQL_MESURE, ligne_mesure(obj))
            cle = "mesures"
        else:
            cur.execute(SQL_ALERTE, ligne_alerte(obj))
            cle = "alertes"
    except (ValueError, TypeError, KeyError):
        stats["illisibles"] += 1
        return
    if cur.rowcount == 1:
        stats[cle] += 1
    else:
        stats["deja_en_base"] += 1


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kafka", default="localhost:9092")
    p.add_argument("--clean", default="health.clean")
    p.add_argument("--alerts", default="health.alerts")
    a = p.parse_args()

    db = psycopg.connect()                     # identifiants lus dans PGHOST/PGUSER/PGDATABASE/PGPASSWORD
    consumer = Consumer({"bootstrap.servers": a.kafka, "group.id": "health-stockage-m6",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([a.clean, a.alerts])

    running = [True]
    signal.signal(signal.SIGINT, lambda *_: running.__setitem__(0, False))
    signal.signal(signal.SIGTERM, lambda *_: running.__setitem__(0, False))
    stats = {"mesures": 0, "alertes": 0, "deja_en_base": 0, "illisibles": 0}
    print(f"=== Stockage M6 : {a.clean} + {a.alerts} -> PostgreSQL – Ctrl+C pour arrêter ===")
    dernier = time.monotonic()

    while running[0]:
        msgs = consumer.consume(500, timeout=0.5)
        if msgs:
            with db.cursor() as cur:
                for m in msgs:
                    if m.error():
                        if m.error().code() != KafkaError._PARTITION_EOF:
                            print(f"[KAFKA] {m.error()}")
                        continue
                    enregistrer(cur, m.topic(), m.value(), stats)
            db.commit()                               # 1) d'abord écrire en base...
            consumer.commit(asynchronous=False)       # 2) ...puis valider la lecture Kafka
        if time.monotonic() - dernier > 10:
            print(f"[stats] {stats}")
            dernier = time.monotonic()

    db.close()
    consumer.close()
    print(f"[stats finales] {stats}")


if __name__ == "__main__":
    main()
