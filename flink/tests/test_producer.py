import csv
import hashlib
import json
from datetime import UTC, datetime, timedelta

import pytest
from shopil_flink import job, producer

PHASES = {"A": 15, "B": 1, "LATE": 2, "C": 7}


class RecordingProducer:
    """Keeps messages in memory. It confirms each one, or fails the event in `fail`."""
    fail = None

    def __init__(self, settings):
        self.sent = []

    def produce(self, topic, value, partition, on_delivery):
        self.sent.append((json.loads(value), partition, on_delivery))

    def flush(self, timeout):
        for offset, (value, partition, on_delivery) in enumerate(self.sent):
            failed = value["event_id"] == self.fail
            on_delivery("broker is down" if failed else None, Receipt(partition, offset))
        return 0


class Receipt:
    def __init__(self, partition, offset):
        self.partition, self.offset, self.timestamp = lambda: partition, lambda: offset, lambda: (1, 0)


def test_the_supplied_files_are_unchanged():
    hashes = {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in producer.EVENTS.parent.iterdir()}
    assert hashes == {
        "shopil_contract.json": "023c8b2e2ac471a80e4e594894fc9b81dc9e7a44ef9f422fbb092e85d4238f3a",
        "shopil_events.csv": "1734ae1ff3b2617de0d09e6055e65ca3f9979078cc6125a1fee0ea809c1a58f9",
        "shopil_reference_checks.json": "656536d3e15efcc60a0cdfe2690f74fac2f5b59a9167724e7311dc6e8d2cabd8",
    }


def test_nothing_is_filtered_sorted_or_repaired():
    messages = [producer.to_message(row) for phase in PHASES for row in producer.read_phase(phase)]
    assert [message["event_id"] for message in messages] == [
        "s001", "s002", "s003", "s004", "s005", "s006", "s007", "s008", "s009", "s010", "s002", "s011", "s012",
        "s013", "s014", "s015", "s016", "s017", "s018", "s019", "s020", "s021", "s022", "s023", "s024",
    ]
    assert messages[1] == messages[10]
    assert messages[5]["event_time"] < messages[4]["event_time"]
    # Exactly these seven fields: `phase` and `send_order` are only for the lesson.
    assert messages[13] == {
        "event_id": "s013", "kind": "order", "event_time": "2026-01-15 10:01:00.000", "product_id": 7,
        "amount_cents": 500, "rating": None, "text": None,
    }
    assert messages[11] == {
        "event_id": "s011", "kind": "review", "event_time": "2026-01-15 10:00:52.000", "product_id": 5,
        "amount_cents": None, "rating": 6, "text": "דירוג מחוץ לטווח",
    }
    assert messages[12]["text"] == "   "


def test_an_unconfirmed_message_stops_the_run(monkeypatch):
    monkeypatch.setattr(producer, "Producer", RecordingProducer)
    assert [receipt["event_id"] for receipt in producer.send_phase("", "topic", "LATE")] == ["s016", "s017"]
    monkeypatch.setattr(RecordingProducer, "fail", "s017")
    with pytest.raises(RuntimeError, match="Confirmed: 1 of 2.*s017: broker is down"):
        producer.send_phase("", "topic", "LATE")
    with pytest.raises(ValueError, match="Unknown phase: D"):
        producer.send_phase("", "topic", "D")


def test_kafka_holds_every_row_of_the_csv(lab):
    start = datetime.now(UTC)
    receipts = {phase: producer.send_phase(job.KAFKA, lab.source_topic, phase) for phase in PHASES}
    assert {phase: len(sent) for phase, sent in receipts.items()} == PHASES
    everything = [receipt for sent in receipts.values() for receipt in sent]
    assert [(receipt["partition"], receipt["offset"]) for receipt in everything] == [(0, offset) for offset in range(25)]
    # Kafka stores the sending time. The historical event time stays inside the message.
    assert all(abs(datetime.fromisoformat(receipt["kafka_time"]) - start) < timedelta(minutes=2) for receipt in everything)

    with producer.EVENTS.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    stored = [message["value"] for message in job.read_topic(lab.source_topic)]
    assert len(stored) == 25
    for row, message in zip(rows, stored):
        as_csv = {name: "" if value is None else str(value) for name, value in message.items()}
        as_csv["event_time"] = as_csv["event_time"].replace(" ", "T") + "Z"
        assert as_csv == {name: value for name, value in row.items() if name not in ("send_order", "phase")}
        assert all(message[name] is None or type(message[name]) is int for name in ("product_id", "amount_cents", "rating"))
