#!/usr/bin/env python3
"""
Smart Health Streaming – M3 : pont MQTT -> Kafka (health.raw)

- s'abonne à health/devices/+/vitals en QoS 1 avec une SESSION PERSISTANTE
  (clean_session=False) : si le pont est arrêté, Mosquitto garde les messages pour lui
- envoie chaque message dans Kafka, topic health.raw, avec la CLÉ = device_id
  (tous les messages d'un même dispositif vont dans la même partition, donc restent dans l'ordre)
- n'ACQUITTE le message MQTT qu'APRÈS confirmation de Kafka (acks=all)
  => aucune perte si Kafka ou le pont tombent : le message est renvoyé (at-least-once)
  => en contrepartie, des DOUBLONS sont possibles : ils sont supprimés en aval par event_id
- ajoute l'heure d'ingestion dans les en-têtes Kafka (distincte de l'heure de mesure)

Lancement :  export MQTT_BRIDGE_PASSWORD=...   puis   ~/venv/bin/python pont_mqtt_kafka.py
"""
import argparse
import os
import signal
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

p = argparse.ArgumentParser()
p.add_argument("--mqtt-host", default="localhost")
p.add_argument("--mqtt-user", default="bridge")
p.add_argument("--mqtt-password", default=os.environ.get("MQTT_BRIDGE_PASSWORD"),
               help="mot de passe du compte bridge (ou variable MQTT_BRIDGE_PASSWORD)")
p.add_argument("--kafka", default="localhost:9092")
p.add_argument("--topic", default="health.raw")
args = p.parse_args()
if not args.mqtt_password:
    raise SystemExit("Mot de passe MQTT manquant : export MQTT_BRIDGE_PASSWORD=... ou --mqtt-password ...")

running = True
stats = {"recus_mqtt": 0, "ecrits_kafka": 0, "erreurs": 0}


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

# ---------------------------------------------------------------- Kafka (producteur)
producer = Producer({
    "bootstrap.servers": args.kafka,
    "enable.idempotence": True,     # le producteur Kafka n'écrit pas deux fois le même envoi
    "acks": "all",                  # Kafka confirme seulement quand le message est bien stocké
    "linger.ms": 5,
    "message.timeout.ms": 300000,   # 5 min de patience si Kafka est arrêté
    "client.id": "pont-mqtt-kafka",
})

# ---------------------------------------------------------------- MQTT (abonné)
try:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="pont-mqtt-kafka",
                         clean_session=False, manual_ack=True)
except AttributeError:
    raise SystemExit("paho-mqtt >= 2.0 requis (pip install 'paho-mqtt>=2')")
client.username_pw_set(args.mqtt_user, args.mqtt_password)
client.reconnect_delay_set(1, 30)


def device_from_topic(topic):          # health/devices/esp32-01/vitals -> esp32-01
    parts = topic.split("/")
    return parts[2] if len(parts) >= 4 else "inconnu"


def on_connect(c, userdata, flags, rc, props=None):
    print(f"[MQTT] connecté (code {rc}), abonnement à health/devices/+/vitals")
    c.subscribe("health/devices/+/vitals", qos=1)


def on_message(c, userdata, msg):
    stats["recus_mqtt"] += 1
    mid, qos = msg.mid, msg.qos

    def livre(err, kmsg):
        if err is None:
            stats["ecrits_kafka"] += 1
            c.ack(mid, qos)            # PUBACK envoyé à Mosquitto seulement maintenant
        else:
            stats["erreurs"] += 1
            print(f"[KAFKA] échec ({err}) : message non acquitté, Mosquitto le renverra")

    producer.produce(
        args.topic,
        key=device_from_topic(msg.topic),
        value=msg.payload,
        headers={"ingest_ts_ms": str(int(time.time() * 1000)), "mqtt_topic": msg.topic},
        on_delivery=livre,
    )


client.on_connect = on_connect
client.on_message = on_message
client.on_disconnect = lambda c, u, f, rc, p=None: print(f"[MQTT] déconnecté ({rc}), reconnexion...")

while running:
    try:
        client.connect(args.mqtt_host, 1883, keepalive=30)
        break
    except OSError as e:
        print(f"[MQTT] broker injoignable ({e}), nouvel essai dans 3 s")
        time.sleep(3)
client.loop_start()
print(f"=== Pont MQTT -> Kafka ({args.kafka}, topic {args.topic}) – Ctrl+C pour arrêter ===")

last = time.monotonic()
while running:
    producer.poll(0.1)                 # traite les confirmations de Kafka
    if time.monotonic() - last > 10:
        print(f"[stats] {stats}")
        last = time.monotonic()

print("Arrêt : envoi des derniers messages à Kafka...")
client.loop_stop()
producer.flush(10)
client.disconnect()
print(f"[stats finales] {stats}")
