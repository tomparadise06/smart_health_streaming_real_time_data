#!/usr/bin/env python3
"""
Smart Health Streaming – M5 : détection d'anomalies EN TEMPS RÉEL (sur le Raspberry Pi)

    health.clean ──► calcul des 12 variables (fenêtre des 30 mesures précédentes, par appareil)
                 ──► z-score (méthode simple) + Isolation Forest (méthode IA)
                 ──► health.alerts  {"kind": "anomaly", "methode": ..., "score": ...}

Le modèle a été entraîné dans le notebook M5 (modele_isolation_forest.joblib) ; les réglages
(variables, fenêtre, min_std, seuil) viennent de config_detecteur.json : les variables sont
calculées EXACTEMENT comme dans le notebook.
label_anomaly n'est JAMAIS utilisé pour détecter. Une alerte algorithmique n'est pas un diagnostic.

Lancement :  ~/venv/bin/python detecteur_anomalies.py
"""
import argparse
import json
import math
import signal
import statistics
import time
import uuid
import warnings
from collections import defaultdict, deque
from datetime import datetime, timezone

import joblib
import numpy as np
from confluent_kafka import Consumer, KafkaError, Producer

# le modèle a été entraîné sur un DataFrame ; ici on lui passe un tableau numpy (même ordre de colonnes)
warnings.filterwarnings("ignore", message="X does not have valid feature names")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Variables:
    """Calcule, message par message, les mêmes 12 variables que le notebook (cellule 5)."""

    def __init__(self, cfg):
        self.mesures, self.fenetre, self.min_std = cfg["mesures"], cfg["fenetre"], cfg["min_std"]
        self.histo = defaultdict(lambda: deque(maxlen=self.fenetre))   # (appareil, mesure) -> valeurs passées
        self.derniere = {}                                              # (appareil, mesure) -> dernière valeur connue

    def calculer(self, ev):
        """Retourne {variable: valeur}, ou None tant qu'il n'y a pas assez d'historique (10 mesures)."""
        x, pret = {}, True
        for m in self.mesures:
            cle = (ev["device_id"], m)
            v = ev.get(m)
            if v is None:                                   # valeur manquante -> dernière connue (ffill)
                v = self.derniere.get(cle)
            if v is None:
                return None
            precedente = self.derniere.get(cle)
            passe = self.histo[cle]
            if len(passe) >= 10 and precedente is not None:
                moyenne = statistics.fmean(passe)
                ecart_type = max(statistics.stdev(passe), self.min_std[m])
                x[f"{m}_val"] = v
                x[f"{m}_ecart"] = v - moyenne
                x[f"{m}_z"] = (v - moyenne) / ecart_type
                x[f"{m}_diff"] = v - precedente
            else:
                pret = False
            passe.append(v)                                 # la mesure actuelle rejoint le passé APRÈS
            self.derniere[cle] = v
        return x if pret else None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--kafka", default="localhost:9092")
    p.add_argument("--clean", default="health.clean")
    p.add_argument("--alerts", default="health.alerts")
    p.add_argument("--modele", default="modele_isolation_forest.joblib")
    p.add_argument("--config", default="config_detecteur.json")
    p.add_argument("--depuis-le-debut", action="store_true", help="relire health.clean depuis le début")
    a = p.parse_args()

    cfg = json.load(open(a.config, encoding="utf-8"))
    modele = joblib.load(a.modele)
    variables = Variables(cfg)
    noms, seuil = cfg["variables"], cfg["seuil_zscore"]

    consumer = Consumer({"bootstrap.servers": a.kafka, "group.id": "health-detecteur-m5",
                         "enable.auto.commit": False,
                         "auto.offset.reset": "earliest" if a.depuis_le_debut else "latest"})
    producer = Producer({"bootstrap.servers": a.kafka, "enable.idempotence": True, "acks": "all"})
    consumer.subscribe([a.clean])

    running = [True]
    signal.signal(signal.SIGINT, lambda *_: running.__setitem__(0, False))
    signal.signal(signal.SIGTERM, lambda *_: running.__setitem__(0, False))
    stats = {"lus": 0, "analyses": 0, "alertes_zscore": 0, "alertes_iforest": 0}
    print(f"=== Détecteur M5 : {a.clean} -> {a.alerts} (z-score + Isolation Forest) – Ctrl+C pour arrêter ===")
    dernier = time.monotonic()

    while running[0]:
        msgs = consumer.consume(100, timeout=0.5)
        for msg in msgs:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[KAFKA] {msg.error()}")
                continue
            stats["lus"] += 1
            try:
                ev = json.loads(msg.value())
            except ValueError:
                continue
            x = variables.calculer(ev)
            if x is None:
                continue
            stats["analyses"] += 1

            # méthode simple : |z| > seuil sur une des 3 mesures
            z = {m: x[f"{m}_z"] for m in cfg["mesures"]}
            hors = {m: round(v, 2) for m, v in z.items() if abs(v) > seuil}
            # méthode IA : Isolation Forest (score_samples : plus c'est bas, plus c'est anormal)
            vecteur = np.array([[x[n] for n in noms]])
            est_anomalie_if = modele.predict(vecteur)[0] == -1
            score_if = round(float(-modele.score_samples(vecteur)[0]), 3)

            for methode, declenche, details in [("zscore", bool(hors), {"z": hors}),
                                                ("isolation_forest", est_anomalie_if, {"score": score_if})]:
                if not declenche:
                    continue
                stats[f"alertes_{'zscore' if methode == 'zscore' else 'iforest'}"] += 1
                alerte = {"alert_id": str(uuid.uuid4()), "kind": "anomaly", "methode": methode,
                          "device_id": ev["device_id"], "event_id": ev.get("event_id"),
                          "timestamp_utc": ev.get("timestamp_utc"), "alert_ts": now_iso(),
                          "valeurs": {m: ev.get(m) for m in cfg["mesures"]}, **details,
                          "message": "Anomalie statistique (pas un diagnostic médical)"}
                producer.produce(a.alerts, key=ev["device_id"], value=json.dumps(alerte, ensure_ascii=False))
        if msgs:
            producer.flush(10)
            consumer.commit(asynchronous=False)
        if time.monotonic() - dernier > 10:
            print(f"[stats] {stats}")
            dernier = time.monotonic()

    producer.flush(10)
    consumer.close()
    print(f"[stats finales] {stats}")


if __name__ == "__main__":
    main()
