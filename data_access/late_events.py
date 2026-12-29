"""Save the source events that were sent after phase B closed its windows, as proof for the gap report."""

from datetime import datetime, timezone
import json
from pathlib import Path
import time
from typing import Literal

from confluent_kafka import Consumer, KafkaException, TopicPartition
from pydantic import BaseModel, ConfigDict

from .availability import build_late_record
from .capture import publish
from .result_rows import Timestamp

PARTITION = 0  # The source topic has a single partition.


class SourceEvent(BaseModel):
    # The seven fields of the course contract. A field that does not apply is an explicit null.
    model_config = ConfigDict(strict=True, extra="forbid")

    event_id: str
    kind: Literal["order", "review"]
    event_time: Timestamp
    product_id: int
    amount_cents: int | None
    rating: int | None
    text: str | None


def read_messages(consumer: Consumer, topic: str, start: int, end: int, seconds: float = 30) -> list:
    """Return exactly the messages at offsets [start, end)."""
    consumer.assign([TopicPartition(topic, PARTITION, start)])
    messages, deadline = [], time.monotonic() + seconds
    while len(messages) < end - start:
        message = consumer.poll(1)
        if message is None:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{topic}: read {len(messages)} of the messages {start}-{end - 1}")
        elif message.error():
            raise KafkaException(message.error())
        else:
            messages.append(message)
    if [message.offset() for message in messages] != list(range(start, end)):
        raise ValueError(f"{topic}: the messages {start}-{end - 1} are not all there")
    return messages


def build_records(run_id: str, messages: list, closed_at: str) -> list[dict]:
    """Turn the messages into citable records, and prove each was sent after phase B was observed."""
    observed_at, records = datetime.now(timezone.utc).isoformat(timespec="milliseconds"), []
    for message in messages:
        _, sent = message.timestamp()
        sent_at = datetime.fromtimestamp(sent / 1000, timezone.utc)
        if sent_at <= datetime.fromisoformat(closed_at):
            raise ValueError(f"Offset {message.offset()} was sent before phase B was observed")
        event = SourceEvent.model_validate_json(message.value()).model_dump()
        records.append({
            **build_late_record(run_id, topic=message.topic(), partition=message.partition(),
                                offset=message.offset(), observed_at=observed_at, event=event),
            "sent_at": sent_at.isoformat(timespec="milliseconds")})
    return records


def save_late_events(manifest_path: Path, manifest: dict) -> Path:
    """Save the events of phase LATE. The phase files give their offsets, so no event is chosen by name."""
    run_id, root = manifest["run_id"], manifest_path.resolve().parent
    phases = {phase: json.loads((root / "results" / f"{phase}.json").read_text(encoding="utf-8"))
              for phase in ("B", "LATE")}
    for phase, observation in phases.items():
        if (observation["run_id"], observation["phase"]) != (run_id, phase):
            raise ValueError(f"Expected phase {phase} of run {run_id}")
    consumer = Consumer({
        # Its own group: reading here never moves the position of Flink or of the results consumer.
        "bootstrap.servers": manifest["bootstrap_servers"], "group.id": f"{run_id}-late-events",
        "enable.auto.commit": False, "auto.offset.reset": "error"})
    try:
        messages = read_messages(consumer, manifest["source_topic"],
                                 phases["B"]["source_next_offset"], phases["LATE"]["source_next_offset"])
    finally:
        consumer.close()
    records = build_records(run_id, messages, phases["B"]["observed_at"])
    path = root / "late-events.json"
    publish(path, json.dumps(records, ensure_ascii=False, indent=2).encode("utf-8"))
    return path
