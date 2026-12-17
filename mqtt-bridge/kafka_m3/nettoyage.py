#!/usr/bin/env python3
"""
Smart Health Streaming – M3/M4 : nettoyage  health.raw -> health.clean / health.alerts

Règles appliquées à chaque message de health.raw (contrat JSON v1.0) :

  A. Message INUTILISABLE -> écarté (absent de health.clean) + alerte technique
       - JSON illisible
       - champ obligatoire absent
       - schema_version non supportée
       - event_id qui n'est pas un UUID
       - timestamp_utc illisible
  B. DOUBLON (event_id déjà vu) -> supprimé (compté, aucune alerte)
  C. Message VALIDE -> publié UNE seule fois dans health.clean (clé = device_id), avec :
       etat_mesure       "normal" | "hors_seuil" | "valeur_manquante"
       champs_concernes  mesures en cause
       controles         avertissements non bloquants (horloge, séquence, valeurs non conformes)
       ingest_ts         heure d'arrivée dans Kafka (distincte de timestamp_utc)
       moyenne_60s       moyenne glissante sur 60 s du dispositif (M4), valeurs null ignorées
     Règles :
       - type : une mesure doit être un nombre ou null (sinon traitée comme hors seuil)
       - plage physique du capteur : hors plage -> valeur mise à null, gardée dans
         valeurs_hors_seuil, quality_flag="suspect", alerte technique
       - valeur manquante (null) -> quality_flag="missing" ; alerte si 3 fois de suite
       - horloge : timestamp_utc null -> horodaté à l'ingestion, quality_flag="suspect" ;
         date dans le futur -> horloge fausse, quality_flag="suspect" ;
         arrivée > 120 s après la mesure -> arrivee_tardive signalée (livraison retardée,
         la mesure reste fiable : quality_flag inchangé)
       - valeurs autorisées : source ∈ {synthetic, demo}, quality_flag ∈ {ok, missing, suspect}
       - séquence (seq) : trou -> perte apparente signalée ; retour en arrière -> désordre ou
         redémarrage du dispositif signalé

Les plages sont des limites PHYSIQUES de capteur (rejet d'artefacts), pas des seuils médicaux.
Les anomalies « inhabituelles mais possibles » relèvent de la détection (M5).

Fiabilité : les offsets Kafka ne sont validés qu'APRÈS publication (reprise sans perte) ; au
démarrage, les event_id déjà présents dans health.clean sont relus (reprise sans doublon).

Lancement :  ~/venv/bin/python nettoyage.py
"""
import argparse
import json
import signal
import time
import uuid
from collections import OrderedDict, deque
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

# ---------------------------------------------------------------- règles du contrat v1.0
REQUIRED = ("schema_version", "event_id", "device_id", "timestamp_utc", "heart_rate_bpm",
            "spo2_pct", "temperature_c", "source", "quality_flag")
MEASURES = ("heart_rate_bpm", "spo2_pct", "temperature_c")
PLAUSIBLE = {"heart_rate_bpm": (25, 230), "spo2_pct": (50, 100), "temperature_c": (30, 43)}  # limites capteur
SUPPORTED_SCHEMAS = {"1.0"}
SOURCES = {"synthetic", "demo"}
QUALITY_FLAGS = {"ok", "missing", "suspect"}
MAX_DELAY_S = 120            # retard toléré entre heure de mesure et heure d'arrivée
MAX_FUTURE_S = 5             # tolérance pour une date légèrement dans le futur
MISSING_ALERT_AFTER = 3      # alerte si une mesure manque N fois de suite
WINDOW_S = 60                # fenêtre de la moyenne glissante (M4)


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def to_iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# ---------------------------------------------------------------- mémoires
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


class MissingTracker:
    """Compte les valeurs manquantes consécutives par dispositif et par mesure."""

    def __init__(self, limit=MISSING_ALERT_AFTER):
        self.limit, self.count = limit, {}

    def update(self, ev):
        alerts = []
        for k in MEASURES:
            key = (ev["device_id"], k)
            if ev.get(k) is None and k not in ev.get("valeurs_hors_seuil", {}):
                self.count[key] = self.count.get(key, 0) + 1
                if self.count[key] == self.limit:
                    alerts.append(f"valeur_manquante:{k} ({self.limit} mesures de suite)")
            else:
                self.count[key] = 0
        return alerts


class SequenceTracker:
    """Suit le compteur seq de chaque dispositif : trous (pertes apparentes) et retours en arrière."""

    def __init__(self):
        self.last = {}

    def update(self, device, seq):
        if not isinstance(seq, int) or isinstance(seq, bool):
            return []
        prev = self.last.get(device)
        if prev is None or seq == prev + 1:            # premier message ou suite normale
            self.last[device] = seq
            return []
        if seq > prev + 1:                              # trou dans la séquence
            self.last[device] = seq
            return [f"perte_apparente:{seq - prev - 1} message(s) entre seq {prev} et {seq}"]
        if seq <= 10:                                   # le compteur repart de zéro
            self.last[device] = seq
            return [f"redemarrage_dispositif:seq {prev} -> {seq}"]
        return [f"desordre:seq {seq} recu apres {prev}"]   # arrivé en retard : on garde prev


class RollingMean:
    """Moyenne glissante sur WINDOW_S secondes, par dispositif, selon l'heure de MESURE."""

    def __init__(self, window_s=WINDOW_S):
        self.window, self.hist = timedelta(seconds=window_s), {}
        self.keep = timedelta(minutes=15)

    def update(self, ev):
        t = parse_ts(ev["timestamp_utc"])
        h = self.hist.setdefault(ev["device_id"], deque())
        h.append((t, {k: ev.get(k) for k in MEASURES}))
        newest = max(x[0] for x in h)
        while h and h[0][0] <= newest - self.window - self.keep:   # garde 15 min d'historique
            h.popleft()                                             # (pour les messages en retard)
        win = [v for (ti, v) in h if t - self.window < ti <= t]   # les 60 s avant CETTE mesure
        res = {}
        for k in MEASURES:
            vals = [v[k] for v in win if v[k] is not None]
            res[k] = round(sum(vals) / len(vals), 2) if vals else None
        res["nb_mesures"] = len(win)
        return res


def parse_ts(ts):
    dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------- validation
def check(raw: bytes):
    """Contrôles BLOQUANTS. Retourne (event, problèmes) ; event=None si le message est écarté."""
    try:
        ev = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, ["json_invalide"]
    if not isinstance(ev, dict):
        return None, ["json_invalide"]
    missing = [k for k in REQUIRED if k not in ev]
    if missing:
        return None, [f"champ_manquant:{m}" for m in missing]
    if ev["schema_version"] not in SUPPORTED_SCHEMAS:
        return None, [f"schema_non_supporte:{ev['schema_version']}"]
    try:
        uuid.UUID(str(ev["event_id"]))
    except ValueError:
        return None, [f"event_id_invalide:{ev['event_id']}"]
    if not isinstance(ev["device_id"], str) or not ev["device_id"]:
        return None, ["device_id_invalide"]
    ts = ev["timestamp_utc"]
    if ts is not None:
        try:
            datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        except ValueError:
            return None, [f"timestamp_invalide:{ts}"]
    return ev, []


def classify(ev):
    """Ajoute etat_mesure / champs_concernes ; retourne les alertes « hors seuil ».
    Priorité : hors_seuil > valeur_manquante > normal."""
    hors, manquants, originales = [], [], {}
    for k in MEASURES:
        v = ev.get(k)
        if v is None:
            manquants.append(k)
            continue
        lo, hi = PLAUSIBLE[k]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not lo <= v <= hi:
            hors.append(k)
            originales[k] = v
            ev[k] = None                       # neutralisée : ne fausse pas les moyennes
    if hors:
        ev["etat_mesure"] = "hors_seuil"
        ev["champs_concernes"] = hors + manquants
        ev["valeurs_hors_seuil"] = originales
        ev["quality_flag"] = "suspect"
    elif manquants:
        ev["etat_mesure"] = "valeur_manquante"
        ev["champs_concernes"] = manquants
        if ev.get("quality_flag") == "ok":
            ev["quality_flag"] = "missing"
    else:
        ev["etat_mesure"] = "normal"
        ev["champs_concernes"] = []
    return [f"hors_seuil:{k}={originales[k]}" for k in hors]


def check_clock_and_values(ev, ingest_dt):
    """Contrôles NON bloquants : horloge et valeurs autorisées. Retourne les avertissements."""
    warnings = []
    ts = ev["timestamp_utc"]
    if ts is None:                                       # ESP32 sans heure NTP
        ev["timestamp_utc"] = to_iso(ingest_dt)
        warnings.append("horloge_absente:horodate_a_l_ingestion")
    else:
        event_dt = parse_ts(ts)
        drift = (ingest_dt - event_dt).total_seconds()
        if drift < -MAX_FUTURE_S:
            warnings.append(f"date_future:{-drift:.1f}s")
        elif drift > MAX_DELAY_S:                        # message gardé puis livré en retard
            warnings.append(f"arrivee_tardive:{drift:.1f}s")
    if ev.get("source") not in SOURCES:
        warnings.append(f"source_inconnue:{ev.get('source')}")
    if ev.get("quality_flag") not in QUALITY_FLAGS:
        warnings.append(f"quality_flag_inconnu:{ev.get('quality_flag')}")
        ev["quality_flag"] = "suspect"
    if any(w.split(":")[0] in ("horloge_absente", "date_future") for w in warnings):
        ev["quality_flag"] = "suspect"
    return warnings


# ---------------------------------------------------------------- sorties
def alert(producer, topic, device, event_id, problems):
    a = {"alert_id": str(uuid.uuid4()), "kind": "technical", "device_id": device, "event_id": event_id,
         "alert_ts": now_iso(), "problems": problems,
         "message": "Problème de qualité de donnée (pas un diagnostic)"}
    producer.produce(topic, key=device, value=json.dumps(a, ensure_ascii=False))


def ingest_time(msg):
    """Heure d'arrivée : en-tête ingest_ts_ms posé par le pont, sinon horodatage Kafka."""
    ms = msg.timestamp()[1]
    for k, v in (msg.headers() or []):
        if k == "ingest_ts_ms":
            try:
                ms = int(v.decode())
            except ValueError:
                pass
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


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


# ---------------------------------------------------------------- traitement d'un message
def process(raw, key, ingest_dt, dedup, missing, sequence, rolling, stats):
    """Retourne (event_pour_clean ou None, liste d'alertes (device, event_id, problèmes))."""
    stats["lus"] += 1
    ev, problems = check(raw)
    device = (key or b"inconnu").decode(errors="replace")
    if ev is None:                                          # A. écarté
        stats["ecartes"] += 1
        return None, [(device, None, problems)]
    if not dedup.add(ev["event_id"]):                       # B. doublon
        stats["doublons_supprimes"] += 1
        print(f"[doublon supprimé] {ev['device_id']} seq={ev.get('seq')} event_id={ev['event_id']}")
        return None, []
    tech = classify(ev)                                     # C. valide
    controles = check_clock_and_values(ev, ingest_dt) + sequence.update(ev["device_id"], ev.get("seq"))
    ev["controles"] = controles
    ev["ingest_ts"] = to_iso(ingest_dt)
    ev["moyenne_60s"] = rolling.update(ev)
    tech += missing.update(ev) + controles
    stats["publies_clean"] += 1
    stats[ev["etat_mesure"]] += 1
    return ev, ([(ev["device_id"], ev["event_id"], tech)] if tech else [])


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

    dedup, missing, sequence, rolling = Dedup(), MissingTracker(), SequenceTracker(), RollingMean()
    print(f"[reprise] {preload(a.kafka, a.clean, dedup)} event_id déjà présents dans {a.clean}")

    consumer = Consumer({"bootstrap.servers": a.kafka, "group.id": "health-nettoyage",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    producer = Producer({"bootstrap.servers": a.kafka, "enable.idempotence": True, "acks": "all"})
    consumer.subscribe([a.raw])
    stats = {"lus": 0, "publies_clean": 0, "normal": 0, "hors_seuil": 0, "valeur_manquante": 0,
             "doublons_supprimes": 0, "ecartes": 0, "alertes": 0}
    print(f"=== Nettoyage {a.raw} -> {a.clean} / {a.alerts} – Ctrl+C pour arrêter ===")
    last = time.monotonic()

    while running[0]:
        msgs = consumer.consume(200, timeout=0.5)
        for m in msgs:
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[KAFKA] {m.error()}")
                continue
            ev, alerts = process(m.value(), m.key(), ingest_time(m), dedup, missing, sequence, rolling, stats)
            for device, event_id, problems in alerts:
                alert(producer, a.alerts, device, event_id, problems)
                stats["alertes"] += 1
            if ev is not None:
                producer.produce(a.clean, key=ev["device_id"], value=json.dumps(ev, ensure_ascii=False))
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