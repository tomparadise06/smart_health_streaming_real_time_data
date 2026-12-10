"""Consommateur Kafka (M4) : lit `health.raw`, écrit `health.clean` et `health.alerts`.

Toute la logique est dans `streaming.pipeline.Pipeline` ; ce fichier ne fait que
les entrées/sorties Kafka.

Garanties :
- au moins une fois : les offsets sont validés APRÈS l'écriture des sorties
  (par lots de `--commit-every`). Après un arrêt brutal, des messages peuvent être
  relus : la déduplication par `event_id` les absorbe (démonstration de reprise).
- l'heure d'ingestion est l'horodatage du message Kafka. Si le pont MQTT->Kafka
  en pose un autre (champ dédié), il faudra adapter `ingest_time_of`.

Usage, depuis la racine du dépôt (Kafka démarré) :
    python -m streaming.consumer --exit-when-idle 15 --metrics-out /tmp/metrics.json
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

from streaming.pipeline import TOPIC_ALERTS, Output, Pipeline

TOPIC_RAW = "health.raw"
TIMESTAMP_NOT_AVAILABLE = 0   # même valeur que confluent_kafka.TIMESTAMP_NOT_AVAILABLE


def ingest_time_of(timestamp: tuple[int, int]) -> datetime | None:
    """`msg.timestamp()` de confluent-kafka -> datetime UTC (ou None si absent)."""
    kind, millis = timestamp
    if kind == TIMESTAMP_NOT_AVAILABLE or millis <= 0:
        return None
    return datetime.fromtimestamp(millis / 1000, tz=timezone.utc)


def handle_record(pipeline: Pipeline, value: bytes | None, ingest_time: datetime | None) -> list[Output]:
    """Octets d'un message Kafka -> sorties. Un message illisible devient une alerte technique."""
    try:
        message = json.loads(value if value is not None else b"")
    except ValueError:    # JSON invalide ou octets non UTF-8
        pipeline.metrics.received += 1
        pipeline.metrics.unparseable += 1
        return [Output(TOPIC_ALERTS, "unknown", {
            "alert_type": "technical",
            "kind": "unparseable_message",
            "device_id": "unknown",
            "event_id": None,
            "timestamp_utc": None,
            "ingest_time": ingest_time.isoformat() if ingest_time else None,
            "size_bytes": len(value or b""),    # jamais le contenu (minimisation)
        })]
    return pipeline.process(message, ingest_time)


def _encode(output: Output) -> tuple[bytes, bytes]:
    return output.key.encode("utf-8"), json.dumps(output.value, ensure_ascii=False).encode("utf-8")


def run(args: argparse.Namespace) -> dict:
    from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

    pipeline = Pipeline(drift_threshold_s=args.drift_threshold)
    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": args.bootstrap, "enable.idempotence": True, "linger.ms": 5})
    delivery_errors: list[str] = []

    def on_delivery(error, _message) -> None:
        if error is not None:
            delivery_errors.append(str(error))

    stop = {"requested": False}
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.update(requested=True))

    consumer.subscribe([args.topic])
    started = last_activity = last_stats = time.monotonic()
    pending_commit = consumed = 0
    try:
        while not stop["requested"]:
            msg = consumer.poll(0.5)
            now = time.monotonic()
            if msg is None:
                producer.poll(0)
                if args.exit_when_idle and consumed and now - last_activity > args.exit_when_idle:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"erreur Kafka : {msg.error()}", file=sys.stderr)
                if msg.error().fatal():
                    raise KafkaException(msg.error())
                continue

            last_activity = now
            consumed += 1
            for output in handle_record(pipeline, msg.value(), ingest_time_of(msg.timestamp())):
                key, value = _encode(output)
                try:
                    producer.produce(output.topic, key=key, value=value, on_delivery=on_delivery)
                except BufferError:
                    producer.poll(1)
                    producer.produce(output.topic, key=key, value=value, on_delivery=on_delivery)
            producer.poll(0)

            pending_commit += 1
            if pending_commit >= args.commit_every:
                producer.flush()
                consumer.commit(asynchronous=False)
                pending_commit = 0

            if args.stats_every and now - last_stats >= args.stats_every:
                print(json.dumps(pipeline.snapshot()), file=sys.stderr)
                last_stats = now
            if args.max_messages and consumed >= args.max_messages:
                break
    finally:
        producer.flush(10)
        if pending_commit:
            consumer.commit(asynchronous=False)
        consumer.close()

    elapsed = time.monotonic() - started
    report = {
        **pipeline.snapshot(),
        "consumed": consumed,
        "elapsed_s": round(elapsed, 2),
        "throughput_msg_s": round(consumed / elapsed, 1) if elapsed else 0.0,
        "delivery_errors": len(delivery_errors),
    }
    if args.metrics_out:
        with open(args.metrics_out, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2)
    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Consommateur health.raw -> health.clean / health.alerts")
    parser.add_argument("--bootstrap", default=None, help="défaut : variable KAFKA_BOOTSTRAP ou localhost:9092")
    parser.add_argument("--group", default="health-consumer")
    parser.add_argument("--topic", default=TOPIC_RAW)
    parser.add_argument("--drift-threshold", type=float, default=5.0, help="secondes (alerte clock_drift)")
    parser.add_argument("--commit-every", type=int, default=100)
    parser.add_argument("--stats-every", type=float, default=10, help="secondes ; 0 = jamais")
    parser.add_argument("--exit-when-idle", type=float, default=0, help="quitte après N s sans message")
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument("--metrics-out", help="écrit les compteurs finaux (JSON), utile pour M8")
    return parser


def main(argv: list[str] | None = None) -> int:
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass
    args = build_parser().parse_args(argv)
    args.bootstrap = args.bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    print(json.dumps(run(args), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
