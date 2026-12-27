from contextlib import closing
import json
import sqlite3

import pytest

from data_access.evidence_cli import read_manifest, start_at_saved_positions
from data_access.results import initialize_cursors, open_results, read_next_offset, save_result, store_message

ROW = {
    "window_start": "2026-01-15T10:00:00.000Z", "window_end": "2026-01-15T10:01:00.000Z",
    "window_size_seconds": 60, "product_id": 7, "order_count": 1, "order_amount_cents": 500,
    "review_count": 0, "negative_review_count": 0, "avg_rating": None, "negative_review_pct": None,
}


def save(db, offset=0, *, run_id="run-1", result_type="metrics_1m", **changes):
    save_result(db, run_id=run_id, result_type=result_type, row={**ROW, **changes},
                topic=f"{run_id}-{result_type}", partition=0, offset=offset)


def saved(db):
    return [(kind, json.loads(payload)) for kind, payload in db.execute(
        "SELECT result_type, payload FROM results ORDER BY run_id, result_type, product_id")]


def test_result_and_position_survive_reopening(tmp_path):
    path = tmp_path / "results.sqlite3"
    with closing(open_results(path)) as db:
        save(db, 0)
        save(db, 1, product_id=8)
    with closing(open_results(path)) as db:
        assert saved(db) == [("metrics_1m", ROW), ("metrics_1m", {**ROW, "product_id": 8})]
        assert read_next_offset(db, "run-1", "run-1-metrics_1m", 0) == 2


def test_failure_between_the_writes_saves_neither(tmp_path):
    path = tmp_path / "results.sqlite3"
    with closing(open_results(path)) as db:
        save(db, 0)
        # Simulated failure: SQLite rejects the position after the result was written.
        db.execute("CREATE TRIGGER fail BEFORE INSERT ON cursors "
                   "BEGIN SELECT RAISE(ABORT, 'simulated failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match="simulated failure"):
            save(db, 1, product_id=8)
        db.execute("DROP TRIGGER fail")
        db.commit()
    with closing(open_results(path)) as db:
        assert saved(db) == [("metrics_1m", ROW)]
        assert read_next_offset(db, "run-1", "run-1-metrics_1m", 0) == 1
        save(db, 1, product_id=8)
        assert read_next_offset(db, "run-1", "run-1-metrics_1m", 0) == 2


def test_result_types_and_runs_do_not_collide(tmp_path):
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        save(db)
        save(db, result_type="top2_1m", rank=1)
        save(db, result_type="alerts_1m", alert_type="negative_reviews")
        save(db, run_id="run-2")
        assert [kind for kind, _ in saved(db)] == ["alerts_1m", "metrics_1m", "top2_1m", "metrics_1m"]
        assert saved(db)[2][1]["rank"] == 1
        # The five-minute topic has sent nothing, so it still starts from the beginning.
        assert read_next_offset(db, "run-1", "run-1-metrics_5m", 0) == 0


TOPICS = {kind: f"run-1-{kind}" for kind in ("metrics_1m", "metrics_5m", "top2_1m", "alerts_1m")}
# The timestamp format that Flink's JSON connector writes.
MESSAGE = {**ROW, "window_start": "2026-01-15 10:00:00", "window_end": "2026-01-15 10:01:00"}


def store(db, message, *, topic="run-1-metrics_1m", offset=0):
    value = message if isinstance(message, bytes | None) else json.dumps(message).encode()
    store_message(db, run_id="run-1", topics=TOPICS, topic=topic, partition=0,
                  offset=offset, value=value)


def test_each_result_type_is_checked_and_stored(tmp_path):
    reviews = {"review_count": 5, "negative_review_count": 4, "avg_rating": 2.2, "negative_review_pct": 80.0}
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        store(db, MESSAGE)
        store(db, {**MESSAGE, "window_end": "2026-01-15 10:05:00", "window_size_seconds": 300},
              topic="run-1-metrics_5m")
        store(db, {**MESSAGE, "rank": 2}, topic="run-1-top2_1m")
        store(db, {**MESSAGE, **reviews, "alert_type": "negative_reviews", "negative_review_threshold": 3},
              topic="run-1-alerts_1m")
        rows = dict(saved(db))
    assert rows["metrics_1m"] == ROW
    assert rows["metrics_5m"]["window_end"] == "2026-01-15T10:05:00.000Z"
    assert rows["top2_1m"] == {**ROW, "rank": 2}
    assert rows["alerts_1m"]["avg_rating"] == 2.2


@pytest.mark.parametrize("bad", [
    b"not json",
    None,
    {key: value for key, value in MESSAGE.items() if key != "product_id"},
    {**MESSAGE, "order_amount_cents": 5.5},
    {**MESSAGE, "order_amount_cents": "500"},
    {**MESSAGE, "order_count": -1},
    {**MESSAGE, "avg_rating": 0.0},
    {**MESSAGE, "avg_rating": 3.0},
    {**MESSAGE, "review_count": 1},
    {**MESSAGE, "window_end": "2026-01-15 10:05:00"},
    {**MESSAGE, "window_start": "2026-01-15T10:00:00+02:00"},
    {**MESSAGE, "rank": 1},
])
def test_bad_message_stops_without_moving_the_position(tmp_path, bad):
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        store(db, MESSAGE, offset=0)
        with pytest.raises(ValueError) as stopped:
            store(db, bad, offset=1)
        assert "offset 1" in stopped.value.__notes__[0]
        assert saved(db) == [("metrics_1m", ROW)]
        assert read_next_offset(db, "run-1", "run-1-metrics_1m", 0) == 1


def test_unknown_topic_is_rejected(tmp_path):
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        with pytest.raises(ValueError, match="Unknown result topic"):
            store(db, MESSAGE, topic="someone-else")
        assert saved(db) == []


class FakeConsumer:
    """Stands in for Kafka: every topic holds messages 0 to 2."""

    def get_watermark_offsets(self, partition, timeout):
        return 0, 3

    def assign(self, partitions):
        self.assigned = {p.topic: p.offset for p in partitions}


def test_consumer_continues_each_topic_from_sqlite(tmp_path):
    path = tmp_path / "results.sqlite3"
    names = list(TOPICS.values())
    with closing(open_results(path)) as db:
        initialize_cursors(db, "run-1", names, 0)
        store(db, MESSAGE)
    with closing(open_results(path)) as db:
        initialize_cursors(db, "run-1", names, 0)  # Restarting must not reset a saved position.
        consumer = FakeConsumer()
        start_at_saved_positions(consumer, db, "run-1", names)
        assert consumer.assigned == {**dict.fromkeys(names, 0), "run-1-metrics_1m": 1}


def test_position_outside_kafka_is_rejected(tmp_path):
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        store(db, MESSAGE, offset=7)
        with pytest.raises(ValueError, match="outside Kafka's range"):
            start_at_saved_positions(FakeConsumer(), db, "run-1", ["run-1-metrics_1m"])


@pytest.mark.parametrize("change", [
    {"schema_version": 2},
    {"topics": {"metrics_1m": "only-one"}},
    {"topics": dict.fromkeys(TOPICS, "same-topic")},
])
def test_invalid_manifest_is_rejected(tmp_path, change):
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"schema_version": 1, "topics": TOPICS, **change}), encoding="utf-8")
    with pytest.raises(ValueError):
        read_manifest(path)
