"""Rejoue un flux synthétique dans `health.raw` (remplace le pont MQTT->Kafka pour les tests).

- les horodatages sont DÉCALÉS pour que le premier message soit « maintenant » :
  sans cela, l'heure de l'événement (2026-12-10 08:00) et celle d'arrivée dans
  Kafka divergeraient et chaque message déclencherait une alerte `clock_drift` ;
- `--speed 1` rejoue en temps réel (3 appareils à 1 Hz = 3 msg/s), `--speed 60`
  va 60 fois plus vite, `--speed 0` envoie tout d'un coup. Hors temps réel,
  l'écart événement/arrivée grandit : augmenter `--drift-threshold` du consommateur ;
- clé Kafka = device_id (ordre garanti par appareil).

Usage, depuis la racine du dépôt :
    python -m streaming.replay --duration 120 --speed 1
    python -m streaming.replay --input ml/data/synthetic_v1.jsonl --speed 0
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import NamedTuple

from ml.generator import generate, iso_utc
from streaming.validation import parse_timestamp_utc

TOPIC_RAW = "health.raw"


class Item(NamedTuple):
    send_after_s: float     # délai depuis le début du rejeu
    key: str
    payload: bytes


def prepare(messages: list[dict], now: datetime, speed: float = 1.0) -> list[Item]:
    """Décale les horodatages pour démarrer à `now` et planifie les envois."""
    if speed < 0:
        raise ValueError("speed doit être >= 0")
    times = [parse_timestamp_utc(m["timestamp_utc"]) for m in messages]
    known = [t for t in times if t is not None]
    if not known:
        first = now
    else:
        first = min(known)

    items = []
    for message, moment in zip(messages, times):
        if moment is None:      # horodatage illisible : on le laisse tel quel (test de robustesse)
            offset, shifted = 0.0, message
        else:
            offset = (moment - first).total_seconds()
            shifted = dict(message, timestamp_utc=iso_utc(now + timedelta(seconds=offset)))
        device = message.get("device_id") if isinstance(message.get("device_id"), str) else "unknown"
        items.append(Item(
            send_after_s=offset / speed if speed > 0 else 0.0,
            key=device,
            payload=json.dumps(shifted, ensure_ascii=False).encode("utf-8"),
        ))
    return items


def load_messages(path: str | None, seed: int, duration: float) -> list[dict]:
    if path:
        with open(path, encoding="utf-8") as handle:
            return [json.loads(line) for line in handle if line.strip()]
    return generate(seed=seed, duration_s=duration)


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Producer

    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass

    parser = argparse.ArgumentParser(description="Rejoue des données synthétiques dans health.raw")
    parser.add_argument("--input", help="fichier JSONL (sinon : génère un flux)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duration", type=float, default=120, help="secondes simulées si pas de --input")
    parser.add_argument("--speed", type=float, default=1.0, help="1 = temps réel, 0 = le plus vite possible")
    parser.add_argument("--bootstrap", default=None)
    parser.add_argument("--topic", default=TOPIC_RAW)
    args = parser.parse_args(argv)

    bootstrap = args.bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    items = prepare(load_messages(args.input, args.seed, args.duration),
                    datetime.now(timezone.utc), args.speed)
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "linger.ms": 5})

    started = time.monotonic()
    for sent, item in enumerate(items, start=1):
        delay = item.send_after_s - (time.monotonic() - started)
        if delay > 0:
            time.sleep(delay)
        try:
            producer.produce(args.topic, key=item.key.encode("utf-8"), value=item.payload)
        except BufferError:
            producer.poll(1)
            producer.produce(args.topic, key=item.key.encode("utf-8"), value=item.payload)
        producer.poll(0)
        if sent % 1000 == 0:
            print(f"{sent}/{len(items)} envoyés", file=sys.stderr)
    producer.flush()
    print(f"{len(items)} messages envoyés dans {args.topic} en {time.monotonic() - started:.1f} s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
