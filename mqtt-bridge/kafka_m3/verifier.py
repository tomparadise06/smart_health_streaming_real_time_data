#!/usr/bin/env python3
"""
Smart Health Streaming – M3 : vérification d'un topic Kafka (preuves pour le rapport)

Relit un topic depuis le début et affiche, par dispositif :
  messages, event_id distincts, DOUBLONS, numéros seq attendus / reçus, PERTES (trous dans seq)

    ~/venv/bin/python verifier.py health.raw
    ~/venv/bin/python verifier.py health.clean
"""
import json
import sys
import uuid
from collections import defaultdict

from confluent_kafka import Consumer, TopicPartition

topic = sys.argv[1] if len(sys.argv) > 1 else "health.raw"
bootstrap = sys.argv[2] if len(sys.argv) > 2 else "localhost:9092"

c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"verif-{uuid.uuid4()}",
              "enable.auto.commit": False, "auto.offset.reset": "earliest"})
md = c.list_topics(topic, timeout=10).topics[topic]
ends = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in md.partitions}
c.assign([TopicPartition(topic, p, 0) for p in md.partitions])

per = defaultdict(lambda: {"n": 0, "ids": set(), "seq": []})
done = {p for p, hi in ends.items() if hi == 0}
while len(done) < len(ends):
    msgs = c.consume(500, timeout=3)
    if not msgs:
        break
    for m in msgs:
        if m.error():
            continue
        try:
            ev = json.loads(m.value())
            d = per[ev["device_id"]]
            d["n"] += 1
            d["ids"].add(ev["event_id"])
            if isinstance(ev.get("seq"), int):
                d["seq"].append(ev["seq"])
        except Exception:
            pass
        if m.offset() + 1 >= ends[m.partition()]:
            done.add(m.partition())
c.close()

print(f"\nTopic {topic}")
print(f"{'dispositif':<12}{'messages':>10}{'distincts':>11}{'doublons':>10}{'seq min-max':>14}{'pertes':>8}")
for dev, d in sorted(per.items()):
    s = sorted(set(d["seq"]))
    attendu = s[-1] - s[0] + 1 if s else 0
    pertes = attendu - len(s)
    rng = f"{s[0]}-{s[-1]}" if s else "-"
    print(f"{dev:<12}{d['n']:>10}{len(d['ids']):>11}{d['n'] - len(d['ids']):>10}{rng:>14}{pertes:>8}")
    if pertes:
        trous = sorted(set(range(s[0], s[-1] + 1)) - set(s))
        print(f"   seq manquants : {trous[:20]}{' ...' if len(trous) > 20 else ''}")
