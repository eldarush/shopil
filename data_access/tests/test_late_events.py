import json

import pytest

from data_access import late_events
from data_access.late_events import build_records, read_messages, save_late_events

CLOSED = "2026-12-29T08:00:00.000+00:00"
CLOSED_MS = 1798531200000
ORDER = {"event_id": "x1", "kind": "order", "event_time": "2026-01-15 10:00:25.000", "product_id": 7,
         "amount_cents": 900, "rating": None, "text": None}


class Message:
    def __init__(self, offset, event=ORDER, sent=CLOSED_MS + 1):
        self._offset, self._event, self._sent = offset, event, sent

    def error(self): return None
    def topic(self): return "run-1-source"
    def partition(self): return 0
    def offset(self): return self._offset
    def timestamp(self): return 1, self._sent
    def value(self): return json.dumps(self._event).encode()


class FakeConsumer:
    """Stands in for Kafka: a topic with these messages, read from the assigned offset."""

    def __init__(self, messages): self.messages = messages
    def assign(self, partitions): self.waiting = [m for m in self.messages if m.offset() >= partitions[0].offset]
    def poll(self, timeout): return self.waiting.pop(0) if self.waiting else None
    def close(self): pass


def test_only_the_messages_between_the_two_phases_are_read():
    consumer = FakeConsumer([Message(offset) for offset in range(6)])
    assert [m.offset() for m in read_messages(consumer, "run-1-source", 3, 5)] == [3, 4]
    assert read_messages(consumer, "run-1-source", 3, 3) == []


def test_missing_messages_are_an_error():
    with pytest.raises(TimeoutError, match="read 1 of the messages 3-4"):
        read_messages(FakeConsumer([Message(3)]), "run-1-source", 3, 5, seconds=0)
    with pytest.raises(ValueError, match="not all there"):
        read_messages(FakeConsumer([Message(4), Message(5)]), "run-1-source", 3, 5)


def test_record_keeps_the_event_and_its_place_in_kafka():
    record, = build_records("run-1", [Message(17)], CLOSED)
    assert record["evidence_id"] == "source/run-1-source/0/17"
    assert (record["topic"], record["partition"], record["offset"]) == ("run-1-source", 0, 17)
    assert {name: record[name] for name in ORDER} == {**ORDER, "event_time": "2026-01-15T10:00:25.000Z"}
    assert record["sent_at"] == "2026-12-29T08:00:00.001+00:00"


def test_event_sent_before_the_windows_closed_is_not_late():
    with pytest.raises(ValueError, match="Offset 17 was sent before phase B"):
        build_records("run-1", [Message(17, sent=CLOSED_MS)], CLOSED)


@pytest.mark.parametrize("change", [{"amount_cents": "900"}, {"extra": 1}, {"kind": "refund"}, {"event_id": None}])
def test_event_that_breaks_the_contract_is_rejected(change):
    with pytest.raises(ValueError):
        build_records("run-1", [Message(17, {**ORDER, **change})], CLOSED)


def test_file_is_saved_once_from_the_offsets_in_the_phase_files(tmp_path, monkeypatch):
    manifest = {"run_id": "run-1", "bootstrap_servers": "unused", "source_topic": "run-1-source"}
    (tmp_path / "results").mkdir()

    def observe(phase, offset, run_id="run-1"):
        (tmp_path / "results" / f"{phase}.json").write_text(json.dumps(
            {"run_id": run_id, "phase": phase, "source_next_offset": offset, "observed_at": CLOSED}))

    observe("B", 3)
    monkeypatch.setattr(late_events, "Consumer", lambda settings: FakeConsumer([Message(o) for o in range(6)]))
    with pytest.raises(FileNotFoundError):  # Phase LATE has not been observed yet.
        save_late_events(tmp_path / "manifest.json", manifest)
    observe("LATE", 5)
    path = save_late_events(tmp_path / "manifest.json", manifest)
    assert path == tmp_path / "late-events.json"
    assert [record["offset"] for record in json.loads(path.read_bytes())] == [3, 4]
    with pytest.raises(FileExistsError):
        save_late_events(tmp_path / "manifest.json", manifest)
    observe("LATE", 5, run_id="run-2")
    with pytest.raises(ValueError, match="Expected phase LATE of run run-1"):
        save_late_events(tmp_path / "manifest.json", manifest)
