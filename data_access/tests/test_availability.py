from contextlib import closing

import pytest

from data_access.availability import build_availability, build_history_records, read_final_rows, windows
from data_access.results import open_results, save_result

TOPICS = {name: f"run-1-{name}" for name in ("metrics_1m", "metrics_5m", "top2_1m", "alerts_1m")}
NOW = "2026-01-15T10:06:00.000Z"


@pytest.fixture
def db(tmp_path):
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        yield db


def save(db, offset, *, run_id="run-1", result_type="metrics_1m", product_id=6):
    """Product 6 had two orders and no reviews between 10:00 and 10:01."""
    save_result(db, run_id=run_id, result_type=result_type, topic=TOPICS[result_type],
                partition=0, offset=offset, row={
                    "window_start": "2026-01-15T10:00:00.000Z", "window_end": "2026-01-15T10:01:00.000Z",
                    "window_size_seconds": 60, "product_id": product_id, "order_count": 2,
                    "order_amount_cents": 10000, "review_count": 0, "negative_review_count": 0,
                    "avg_rating": None, "negative_review_pct": None})


def capture(db, start, end, products=(5, 6)):
    start, end = f"2026-01-15T{start}:00Z", f"2026-01-15T{end}:00Z"
    rows = read_final_rows(db, "run-1", start, end)
    return rows, build_availability(rows, run_id="run-1", topics=TOPICS, product_ids=list(products),
                                    start=start, end=end, observed_at=NOW)


def test_orders_without_reviews_are_final_with_no_rating(db):
    save(db, 0)
    (row,), records = capture(db, "10:00", "10:01")
    assert (row["order_amount_cents"], row["review_count"]) == (10000, 0)
    assert row["avg_rating"] is None and row["negative_review_pct"] is None
    assert [(r["product_id"], r["status"], r.get("row_id")) for r in records] == [
        (5, "no_final_result", None), (6, "final", row["evidence_id"])]


def test_open_minute_is_missing_for_each_product_and_never_zero(db):
    save(db, 0)
    rows, records = capture(db, "10:05", "10:06", products=(5, 6, 7, 8))
    assert rows == []
    assert [r["product_id"] for r in records] == [5, 6, 7, 8]
    for record in records:
        assert record["status"] == "no_final_result"
        assert (record["window_start"], record["window_end"]) == (
            "2026-01-15T10:05:00.000Z", "2026-01-15T10:06:00.000Z")
        assert record["cursor_topic"] == TOPICS["metrics_1m"]
        assert not {"row_id", "order_count", "order_amount_cents", "review_count"} & record.keys()


def test_an_absent_alert_or_rank_is_not_reported_missing(db):
    save(db, 0)
    save(db, 0, result_type="top2_1m")
    _, records = capture(db, "10:00", "10:05")
    missing = [r["result_type"] for r in records if r["status"] == "no_final_result"]
    assert missing.count("metrics_1m") == 9 and missing.count("metrics_5m") == 2 and len(missing) == 11
    assert [r["result_type"] for r in records if r["status"] == "final"] == ["metrics_1m", "top2_1m"]


def test_ids_are_unique_and_stay_the_same_when_more_results_arrive(db):
    save(db, 0)
    (first,), before = capture(db, "10:00", "10:01")
    save(db, 1, product_id=5)
    rows, after = capture(db, "10:00", "10:05")
    assert first in rows
    assert {r["evidence_id"] for r in before} <= {r["evidence_id"] for r in after}
    ids = [r["evidence_id"] for r in rows + after]
    assert len(ids) == len(set(ids))


def test_other_runs_are_not_read_and_are_rejected(db):
    save(db, 0, run_id="run-2")
    assert capture(db, "10:00", "10:01")[0] == []
    foreign = read_final_rows(db, "run-2", "2026-01-15T10:00:00Z", "2026-01-15T10:01:00Z")
    with pytest.raises(ValueError, match="not from run run-1"):
        build_availability(foreign, run_id="run-1", topics=TOPICS, product_ids=[6],
                           start="2026-01-15T10:00:00Z", end="2026-01-15T10:01:00Z", observed_at=NOW)


def test_a_result_outside_the_question_is_rejected(db):
    save(db, 0)
    rows, _ = capture(db, "10:00", "10:01")
    with pytest.raises(ValueError, match="outside"):
        build_availability(rows, run_id="run-1", topics=TOPICS, product_ids=[6],
                           start="2026-01-15T10:01:00Z", end="2026-01-15T10:02:00Z", observed_at=NOW)


@pytest.mark.parametrize("start, end, starts", [
    ("10:00:00", "10:02:00", ["10:00", "10:01"]), ("10:00:30", "10:02:30", ["10:01"]),
    ("10:00:10", "10:00:50", [])])
def test_only_whole_windows_inside_the_range_count(start, end, starts):
    found = windows(f"2026-01-15T{start}Z", f"2026-01-15T{end}Z", 60)
    assert [window_start[11:16] for window_start, _ in found] == starts


def test_history_is_separate_from_the_stream(db):
    save(db, 0)
    (row,), _ = capture(db, "10:00", "10:01")
    product = {"product_id": 6, "product_name": "mug", "category": "home", "review_count": 9,
               "avg_rating": 4.0, "negative_reviews": 1, "paid_orders": 3, "revenue": "100.10"}
    dates = {"paid_orders": {"start": "2025-01-02", "end": "2025-01-06"},
             "reviews": {"start": "2025-01-03", "end": "2025-01-04"}}
    record, = build_history_records([product], {"history_version": "sha256:abc", **dates})
    assert (record["evidence_id"], record["history_version"]) == ("history/6", "sha256:abc")
    assert record["coverage"] == dates
    assert (record["revenue"], record["units"]["revenue"]) == ("100.10", "ILS")
    assert (row["order_amount_cents"], row["units"]["order_amount_cents"]) == (10000, "agorot")
    # The historical rating never fills in the rating that the stream does not have.
    assert (record["avg_rating"], row["avg_rating"]) == (4.0, None)
    assert "order_amount_cents" not in record and "revenue" not in row
