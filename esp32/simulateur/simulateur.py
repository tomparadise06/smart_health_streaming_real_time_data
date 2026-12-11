#!/usr/bin/env python3
"""
Smart Health Streaming – 2e dispositif logique SIMULÉ (esp32-02)
Usage PÉDAGOGIQUE : données synthétiques, aucun usage clinique.

Imite un ESP32 : toutes les 3 s, simule fréquence cardiaque, SpO2, température,
construit le même JSON que l'ESP32 réel (contrat v1.0) et le publie en MQTT QoS 1
sur health/devices/esp32-02/vitals. Reconnexion automatique, messages gardés en
mémoire pendant une coupure du broker.

Lancement (sur le Raspberry Pi) :
    python3 simulateur.py
Options :
    export MQTT_PASSWORD=...   (mot de passe du compte esp32-02, jamais écrit dans le code)
    python3 simulateur.py --device esp32-02 --host localhost --period 3
"""
import argparse
import os
import json
import math
import random
import time
import uuid
from collections import deque
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

# ------------------------------------------------------------------ paramètres
p = argparse.ArgumentParser(description="Simulateur de dispositif Smart Health")
p.add_argument("--device", default="esp32-02", help="nom du dispositif = compte MQTT")
p.add_argument("--password", default=os.environ.get("MQTT_PASSWORD"),
               help="mot de passe du compte MQTT (ou variable MQTT_PASSWORD)")
p.add_argument("--host", default="localhost", help="adresse du broker Mosquitto")
p.add_argument("--port", type=int, default=1883)
p.add_argument("--period", type=float, default=3.0, help="secondes entre 2 mesures (2 à 5)")
p.add_argument("--seed", type=int, default=None, help="graine aléatoire (reproductibilité)")
args = p.parse_args()
if not args.password:
    raise SystemExit("Mot de passe MQTT manquant : export MQTT_PASSWORD=... ou --password ...")
if not 2 <= args.period <= 5:
    raise SystemExit("--period doit être entre 2 et 5 s (consigne M1)")

TOPIC = f"health/devices/{args.device}/vitals"
rng = random.Random(args.seed)

# Profil un peu différent de l'ESP32 réel (autre « patient »)
HR_BASE, HR_SLOW, HR_PERIOD, HR_NOISE = 78.0, 4.0, 40.0, 1.8
SPO2_BASE, SPO2_SLOW, SPO2_PERIOD, SPO2_NOISE = 97.0, 0.4, 55.0, 0.35
TEMP_BASE, TEMP_SLOW, TEMP_PERIOD, TEMP_NOISE = 36.9, 0.1, 200.0, 0.04
ANOMALY_PROB, MISSING_PROB = 0.01, 0.005

# ------------------------------------------------------------------ PARTIE A : génération
state = {"seq": 0, "kind": None, "length": 0, "remaining": 0, "amp": 0.0,
         "phase": rng.uniform(0, 2 * math.pi)}


def simulate():
    """Retourne (hr, spo2, temp, label, missing) ; une valeur absente vaut None."""
    k, ph = state["seq"], state["phase"]
    hr = HR_BASE + HR_SLOW * math.sin(k / HR_PERIOD + ph) + rng.gauss(0, HR_NOISE)
    spo2 = SPO2_BASE + SPO2_SLOW * math.sin(k / SPO2_PERIOD + ph) + rng.gauss(0, SPO2_NOISE)
    temp = TEMP_BASE + TEMP_SLOW * math.sin(k / TEMP_PERIOD + ph) + rng.gauss(0, TEMP_NOISE)

    # démarrage aléatoire d'une anomalie
    if state["kind"] is None and rng.random() < ANOMALY_PROB:
        kind = rng.choice(["tachycardia_spike", "desaturation", "fever_drift"])
        length = rng.randint(6, 20)
        amp = {"tachycardia_spike": rng.uniform(35, 60), "desaturation": rng.uniform(6, 12),
               "fever_drift": rng.uniform(1.5, 2.5)}[kind]
        state.update(kind=kind, length=length, remaining=length, amp=amp)
        print(f"[SIM] anomalie injectée : {kind} pendant {length} mesures")

    # application de l'anomalie (cloche ou montée progressive)
    label = state["kind"]
    if label:
        prog = 1 - state["remaining"] / state["length"]
        bell = math.sin(math.pi * (prog + 0.5 / state["length"]))
        if label == "tachycardia_spike":
            hr += state["amp"] * bell
        elif label == "desaturation":
            spo2 -= state["amp"] * bell
        else:
            temp += state["amp"] * min(1.0, 2 * prog + 0.2)
        state["remaining"] -= 1
        if state["remaining"] <= 0:
            state["kind"] = None
    spo2 = min(spo2, 100.0)

    # perte de contact simulée -> null
    missing = rng.random() < MISSING_PROB
    values = [round(hr, 1), round(spo2, 1), round(temp, 2)]
    if missing:
        values[rng.randrange(3)] = None
    return (*values, label, missing)


def build_event():
    hr, spo2, temp, label, missing = simulate()
    event = {
        "schema_version": "1.0",
        "event_id": str(uuid.uuid4()),
        "device_id": args.device,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "heart_rate_bpm": hr,
        "spo2_pct": spo2,
        "temperature_c": temp,
        "source": "synthetic",
        "quality_flag": "missing" if missing else "ok",
        "seq": state["seq"],
        "label_anomaly": label,
    }
    state["seq"] += 1
    return event


# ------------------------------------------------------------------ PARTIE B : MQTT
try:   # paho-mqtt 2.x
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=args.device, clean_session=False)
except AttributeError:   # paho-mqtt 1.x
    client = mqtt.Client(client_id=args.device, clean_session=False)
client.username_pw_set(args.device, args.password)
client.reconnect_delay_set(min_delay=1, max_delay=30)      # reconnexion automatique
connected = {"ok": False}


def on_connect(c, userdata, flags, rc, properties=None):
    connected["ok"] = (rc == 0)
    print(f"[MQTT] {'connecté au broker' if rc == 0 else f'connexion refusée (code {rc})'}")


def on_disconnect(c, userdata, *rest):
    connected["ok"] = False
    print("[MQTT] déconnecté, reconnexion automatique...")


client.on_connect = on_connect
client.on_disconnect = on_disconnect

while True:   # attendre que le broker soit joignable au démarrage
    try:
        client.connect(args.host, args.port, keepalive=30)
        break
    except OSError as e:
        print(f"[MQTT] broker injoignable ({e}), nouvel essai dans 3 s")
        time.sleep(3)
client.loop_start()

# ------------------------------------------------------------------ boucle principale
print(f"=== Smart Health – {args.device} – simulateur (toutes les {args.period} s) – Ctrl+C pour arrêter ===")
backlog = deque(maxlen=2000)          # messages gardés pendant une coupure
next_tick = time.monotonic()
try:
    while True:
        backlog.append(json.dumps(build_event()))
        while backlog and connected["ok"]:
            info = client.publish(TOPIC, backlog[0], qos=1)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                break
            print(f"[envoyé] {backlog.popleft()}")
        if backlog and not connected["ok"]:
            print(f"[en attente] {len(backlog)} message(s) en mémoire")
        next_tick += args.period
        time.sleep(max(0.0, next_tick - time.monotonic()))
except KeyboardInterrupt:
    print("\nArrêt du simulateur.")
finally:
    client.loop_stop()
    client.disconnect()
