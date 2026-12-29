"""Read final Flink results from Kafka into SQLite, and freeze them for one question."""

import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from confluent_kafka import Consumer, KafkaException, TopicPartition

from .capture import capture
from .late_events import save_late_events
from .result_rows import RESULT_TYPES
from .results import initialize_cursors, open_results, read_next_offset, store_message

PARTITION = 0  # Every result topic has a single partition.


def read_manifest(path: Path) -> dict:
    manifest = json.loads(path.read_text(encoding="utf-8"))
    topics = manifest["topics"]
    if manifest["schema_version"] != 1:
        raise ValueError("Unsupported manifest version")
    if set(topics) != set(RESULT_TYPES) or len(set(topics.values())) != len(topics):
        raise ValueError(f"Manifest needs one distinct topic for each of {sorted(RESULT_TYPES)}")
    return manifest


def start_at_saved_positions(consumer: Consumer, db, run_id: str, topics: list[str]) -> None:
    """Continue every topic from its position in SQLite, never from Kafka's own bookmark."""
    positions = []
    for topic in topics:
        position = read_next_offset(db, run_id, topic, PARTITION)
        first, end = consumer.get_watermark_offsets(TopicPartition(topic, PARTITION), timeout=30)
        if not first <= position <= end:
            raise ValueError(f"{topic}: saved position {position} is outside Kafka's range {first}-{end}")
        positions.append(TopicPartition(topic, PARTITION, position))
    consumer.assign(positions)


def consume(manifest_path: Path) -> None:
    """Store results until stopped. Any bad message stops the process with an error."""
    manifest = read_manifest(manifest_path)
    run_id, topics = manifest["run_id"], manifest["topics"]
    ready = manifest_path.parent / "consumer-ready.json"
    ready.unlink(missing_ok=True)  # Left behind by a consumer that was killed.
    consumer = Consumer({
        "bootstrap.servers": manifest["bootstrap_servers"], "group.id": f"{run_id}-evidence",
        "enable.auto.commit": False, "auto.offset.reset": "error",
        "isolation.level": "read_committed",
    })
    try:
        with closing(open_results(manifest_path.parent / "results.sqlite3")) as db:
            initialize_cursors(db, run_id, list(topics.values()), PARTITION)
            start_at_saved_positions(consumer, db, run_id, list(topics.values()))
            temporary = ready.with_suffix(".tmp")
            temporary.write_text(json.dumps({"run_id": run_id, "topics": topics}), encoding="utf-8")
            os.replace(temporary, ready)
            while True:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                store_message(db, run_id=run_id, topics=topics, topic=message.topic(),
                              partition=message.partition(), offset=message.offset(),
                              value=message.value())
    finally:
        ready.unlink(missing_ok=True)
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("consume", help="Store results until stopped with Ctrl+C")
    command.add_argument("--manifest", type=Path, required=True)
    command = commands.add_parser("late-events", help="Save the source events of phase LATE and print the path")
    command.add_argument("--manifest", type=Path, required=True)
    command = commands.add_parser("capture", help="Freeze the evidence for one question and print its path")
    command.add_argument("--manifest", type=Path, required=True)
    command.add_argument("--warehouse", type=Path, required=True)
    command.add_argument("--request", type=Path, required=True)
    args = parser.parse_args()
    if args.command != "consume":
        manifest = read_manifest(args.manifest)
        if args.command == "capture":
            path = capture(args.manifest, manifest, args.warehouse, args.request)
        else:
            path = save_late_events(args.manifest, manifest)
        print("sha256", sha256(path.read_bytes()).hexdigest(), file=sys.stderr)
        sys.stdout.reconfigure(encoding="utf-8")  # The path may contain Hebrew; the manager page reads UTF-8.
        print(path)
        return
    try:
        consume(args.manifest)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
