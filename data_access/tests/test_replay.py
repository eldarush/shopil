from contextlib import closing
import json

import pytest

from data_access.results import ResultConflict, open_results, read_next_offset, save_result

ROW = {
    "window_start": "2026-01-15T10:00:00.000Z", "window_end": "2026-01-15T10:01:00.000Z",
    "window_size_seconds": 60, "product_id": 7, "order_count": 1, "order_amount_cents": 500,
    "review_count": 0, "negative_review_count": 0, "avg_rating": None, "negative_review_pct": None,
    "rank": 1,
}


@pytest.fixture
def path(tmp_path):
    return tmp_path / "results.sqlite3"


def save(db, offset, *, run_id="run-1", result_type="top2_1m", **changes):
    save_result(db, run_id=run_id, result_type=result_type, row={**ROW, **changes},
                topic=f"{run_id}-{result_type}", partition=0, offset=offset)


def saved(db):
    return [(offset, json.loads(payload)) for offset, payload in db.execute(
        "SELECT offset, payload FROM results ORDER BY run_id, result_type")]


def position(db):
    return read_next_offset(db, "run-1", "run-1-top2_1m", 0)


@pytest.mark.parametrize("repeat_offset, next_offset", [(0, 1), (1, 2), (9, 10)])
def test_identical_repeat_keeps_the_first_row_and_moves_on(path, repeat_offset, next_offset):
    with closing(open_results(path)) as db:
        save(db, 0)
    with closing(open_results(path)) as db:
        save(db, repeat_offset)
    with closing(open_results(path)) as db:
        assert saved(db) == [(0, ROW)]
        assert position(db) == next_offset
        assert db.execute("SELECT count(*) FROM conflicts").fetchone() == (0,)


def test_repeating_an_old_message_never_moves_the_position_back(path):
    with closing(open_results(path)) as db:
        save(db, 0)
        save(db, 1, product_id=8)
        save(db, 0)
        assert position(db) == 2


@pytest.mark.parametrize("change", [
    {"order_amount_cents": 900}, {"avg_rating": 0.0}, {"rank": 2}])
def test_conflict_stops_and_keeps_both_versions(path, change):
    with closing(open_results(path)) as db:
        save(db, 0)
    for _ in range(2):  # Restarting meets the same conflict and records it once.
        with closing(open_results(path)) as db, pytest.raises(ResultConflict, match="Offset 1 contradicts offset 0"):
            save(db, 1, **change)
    with closing(open_results(path)) as db:
        assert saved(db) == [(0, ROW)]
        assert position(db) == 1
        (first, first_payload, second, second_payload), = db.execute(
            "SELECT first_offset, first_payload, offset, payload FROM conflicts")
        assert (first, json.loads(first_payload)) == (0, ROW)
        assert (second, json.loads(second_payload)) == (1, {**ROW, **change})


def test_other_types_and_runs_are_not_repeats(path):
    with closing(open_results(path)) as db:
        save(db, 0)
        save(db, 0, result_type="metrics_1m", order_amount_cents=900)
        save(db, 0, run_id="run-2", order_amount_cents=900)
        assert len(saved(db)) == 3
        assert position(db) == 1
