"""Send the assignment's events to Kafka exactly as supplied. Only Flink SQL filters them."""

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Producer

EVENTS = Path(__file__).parents[3] / "input" / "shopil_events.csv"


def read_phase(phase):
    """Return the CSV rows of one phase, in the order they must be sent."""
    with EVENTS.open(encoding="utf-8", newline="") as stream:
        rows = [row for row in csv.DictReader(stream) if row["phase"] == phase]
    if not rows:
        raise ValueError(f"Unknown phase: {phase}")
    return sorted(rows, key=lambda row: int(row["send_order"]))


def to_message(row):
    """Change only the format: SQL timestamps, real numbers, and null for an empty cell."""
    def number(name):
        return int(row[name]) if row[name] else None

    moment = datetime.fromisoformat(row["event_time"]).astimezone(UTC).replace(tzinfo=None)
    return {
        "event_id": row["event_id"],
        "kind": row["kind"],
        "event_time": moment.isoformat(sep=" ", timespec="milliseconds"),
        "product_id": number("product_id"),
        "amount_cents": number("amount_cents"),
        "rating": number("rating"),
        "text": row["text"] or None,
    }


def send_phase(bootstrap, topic, phase):
    """Send one phase to partition 0 and return Kafka's receipt for every message."""
    receipts, errors = [], []

    def delivered(row, sent_at):
        def callback(error, message):
            if error:
                errors.append(f"{row['event_id']}: {error}")
                return
            receipts.append({
                "send_order": int(row["send_order"]),
                "event_id": row["event_id"],
                "sent_at": sent_at,
                "partition": message.partition(),
                "offset": message.offset(),
                "kafka_time": utc(message.timestamp()[1] / 1000),
            })
        return callback

    rows = read_phase(phase)
    producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})
    for row in rows:
        value = json.dumps(to_message(row), ensure_ascii=False).encode()
        producer.produce(topic, value=value, partition=0, on_delivery=delivered(row, utc(datetime.now(UTC).timestamp())))
    if producer.flush(30) or errors:
        raise RuntimeError(f"Phase {phase} was only partly sent. Start a new run, because sending it again would "
                           f"repeat events. Confirmed: {len(receipts)} of {len(rows)}. {errors}")
    return receipts


def utc(seconds):
    return datetime.fromtimestamp(seconds, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
