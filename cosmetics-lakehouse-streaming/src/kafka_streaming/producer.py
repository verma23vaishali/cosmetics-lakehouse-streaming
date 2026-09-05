"""
Kafka producer: replays raw cosmetics-shop click-stream events onto a Kafka
topic at a configurable rate, simulating the real-time event feed a shop's
tracking pixel would normally push directly to Kafka.

Run against a local broker (see docker/docker-compose.yml):

    python -m src.kafka_streaming.producer \
        --input data/raw_sample/events_incremental_2019-12-03_04.csv \
        --events-per-second 500

Each message is wrapped in a small envelope (source_file, produced_at) so the
Structured Streaming consumer can trace any bad record back to where it came
from -- useful once you're staring at a dead-letter queue at 2am.
"""

import argparse
import csv
import json
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from src.utils.schema import KAFKA_TOPIC, KAFKA_BOOTSTRAP_SERVERS


def _row_to_payload(row: dict) -> dict:
    """Cast CSV strings to the numeric/JSON types the consumer schema expects.

    Left deliberately permissive: a malformed price or id becomes None rather
    than raising, so the *pipeline's* data-quality gate (not the producer) is
    what decides whether a record is good enough to reach Silver. Quarantine
    logic belongs in one place, not scattered across every hop.
    """
    def to_int(v):
        try:
            return int(v) if v not in (None, "") else None
        except ValueError:
            return None

    def to_float(v):
        try:
            return float(v) if v not in (None, "") else None
        except ValueError:
            return None

    return {
        "event_time": row.get("event_time"),
        "event_type": row.get("event_type"),
        "product_id": to_int(row.get("product_id")),
        "category_id": to_int(row.get("category_id")),
        "category_code": row.get("category_code") or None,
        "brand": row.get("brand") or None,
        "price": to_float(row.get("price")),
        "user_id": to_int(row.get("user_id")),
        "user_session": row.get("user_session"),
    }


def stream_csv_to_kafka(
    input_path: str,
    topic: str = KAFKA_TOPIC,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
    events_per_second: int = 500,
) -> int:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        linger_ms=50,
        acks="all",
        retries=5,
    )

    sleep_between = 1.0 / events_per_second if events_per_second > 0 else 0
    sent = 0

    with open(input_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            envelope = {
                "source_file": input_path,
                "produced_at": datetime.now(timezone.utc).isoformat(),
                "payload": _row_to_payload(row),
            }
            # Partition by user_session so all events in one browsing
            # session land on the same partition and preserve order --
            # session-level features downstream depend on that ordering.
            key = row.get("user_session")
            producer.send(topic, key=key, value=envelope)
            sent += 1
            if sleep_between:
                time.sleep(sleep_between)
            if sent % 5000 == 0:
                producer.flush()
                print(f"[producer] sent {sent} events to '{topic}'")

    producer.flush()
    producer.close()
    print(f"[producer] done. total events sent: {sent}")
    return sent


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Path to source CSV")
    parser.add_argument("--topic", default=KAFKA_TOPIC)
    parser.add_argument("--bootstrap-servers", default=KAFKA_BOOTSTRAP_SERVERS)
    parser.add_argument(
        "--events-per-second",
        type=int,
        default=500,
        help="Throttle to simulate real-time arrival rate (0 = no throttle)",
    )
    args = parser.parse_args()
    stream_csv_to_kafka(
        args.input, args.topic, args.bootstrap_servers, args.events_per_second
    )
