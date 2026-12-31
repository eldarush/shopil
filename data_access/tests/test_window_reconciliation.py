"""The gap report, on a small run with its own numbers. The results are saved in SQLite the way the consumer does."""

from contextlib import closing
import json
import sqlite3

import pytest
from test_capture import FIRST_MINUTE, TOPICS, ask, run  # noqa: F401 - run is a fixture

from data_access import capture as capture_module
from data_access.availability import build_late_record
from data_access.results import open_results, save_result

RANGE = ("2026-01-15T10:00:00Z", "2026-01-15T10:05:00Z")
MINUTE_1 = ("2026-01-15T10:00:00.000Z", "2026-01-15T10:01:00.000Z")
MINUTE_2 = ("2026-01-15T10:01:00.000Z", "2026-01-15T10:02:00.000Z")
FIVE = ("2026-01-15T10:00:00.000Z", "2026-01-15T10:05:00.000Z")
# Minutes 300 + 200 + 50 = 550. Five minutes 300 + 290 = 590. The late order of 40 is the gap.
B_ROWS = [("metrics_1m", *MINUTE_1, 5, 300), ("metrics_1m", *MINUTE_1, 7, 200),
          ("top2_1m", *MINUTE_1, 5, 300), ("alerts_1m", *MINUTE_1, 5, 300)]
C_ROWS = [*B_ROWS, ("metrics_1m", *MINUTE_2, 7, 50), ("metrics_5m", *FIVE, 5, 300), ("metrics_5m", *FIVE, 7, 290)]


def save(run, rows, first_offset=0, run_id="run-1"):  # noqa: F811
    with closing(open_results(run / "results.sqlite3")) as db:
        for offset, (result_type, start, end, product_id, cents) in enumerate(rows, first_offset):
            save_result(db, run_id=run_id, result_type=result_type, topic=TOPICS[result_type], partition=0, offset=offset,
                        row={"window_start": start, "window_end": end, "product_id": product_id, "order_amount_cents": cents,
                             "window_size_seconds": 300 if result_type == "metrics_5m" else 60})


def publish_phase(run, name, minute, source_next_offset, rows):  # noqa: F811
    (run / "results").mkdir(exist_ok=True)
    (run / "results" / f"{name}.json").write_text(json.dumps({
        "run_id": "run-1", "phase": name, "observed_at": f"2026-12-27T09:{minute:02}:00Z",
        "source_next_offset": source_next_offset, "observed_keys": [row[:4] for row in rows]}), encoding="utf-8")


def save_late(run, cents=40, run_id="run-1", minute=15):  # noqa: F811
    events = [("e2", "review", 5, None, 1), ("e3", "order", 7, cents, None)]
    (run / "late-events.json").write_text(json.dumps([
        build_late_record(run_id, topic="run-1-source", partition=0, offset=offset, observed_at=f"2026-12-27T09:{minute:02}:00Z",
                          event={"event_id": event_id, "kind": kind, "event_time": "2026-01-15T10:00:25Z", "product_id": product_id,
                                 "amount_cents": amount, "rating": rating, "text": None})
        for offset, (event_id, kind, product_id, amount, rating) in enumerate(events, 1)]), encoding="utf-8")


@pytest.fixture
def complete(run):  # noqa: F811
    save(run, C_ROWS)
    for name, minute, position, rows in [("A", 5, 0, []), ("B", 10, 1, B_ROWS), ("LATE", 20, 3, B_ROWS), ("C", 30, 4, C_ROWS)]:
        publish_phase(run, name, minute, position, rows)
    save_late(run)
    return run


def snapshot(run, request_id="one", period=RANGE):  # noqa: F811
    return json.loads(ask(run, request_id, period).read_bytes())


def test_the_late_order_is_the_whole_gap(complete):
    captured = snapshot(complete)
    report = captured["reconciliation"]
    assert (report["minute_cents"], report["five_minute_cents"], report["delta_cents"]) == (550, 590, 40)
    assert (report["window_start"], report["window_end"], report["units"]) == (*FIVE, "agorot")
    # Five metric rows and three proofs. The rank and the alert are not part of the sums.
    metrics = [row["evidence_id"] for row in captured["rows"] if row["result_type"].startswith("metrics")]
    proofs = [record["evidence_id"] for record in captured["source_evidence"]]
    assert (len(metrics), len(proofs)) == (5, 3) and sorted(report["source_ids"]) == sorted(metrics + proofs)


def test_the_saved_sql_gives_the_same_numbers_again(complete):
    report = snapshot(complete)["reconciliation"]
    with closing(sqlite3.connect(complete / "results.sqlite3")) as db:
        assert db.execute(report["query"]["sql"], report["query"]["bindings"]).fetchall() == [(550, 590, 40)]


def test_other_runs_and_later_windows_are_not_summed(complete):
    save(complete, [("metrics_1m", *MINUTE_2, 7, 7000)], run_id="run-2")
    save(complete, [("metrics_1m", "2026-01-15T10:05:00.000Z", "2026-01-15T10:06:00.000Z", 7, 7000)], first_offset=50)
    assert snapshot(complete)["reconciliation"]["minute_cents"] == 550


@pytest.mark.parametrize("missing", ["results/B.json", "results/LATE.json", "results/C.json", "late-events.json"])
def test_no_report_without_every_phase_and_the_late_events(complete, missing):
    (complete / missing).unlink()
    assert snapshot(complete)["reconciliation"] is None


@pytest.mark.parametrize("missing", range(len(C_ROWS)))
def test_no_report_while_one_result_is_missing(complete, missing):
    result_type, start, _, product_id, _ = C_ROWS[missing]
    with closing(sqlite3.connect(complete / "results.sqlite3")) as db, db:
        assert db.execute("DELETE FROM results WHERE result_type = ? AND window_start = ? AND product_id = ?",
                          [result_type, start, product_id]).rowcount == 1
    assert snapshot(complete)["reconciliation"] is None


@pytest.mark.parametrize("period", [FIRST_MINUTE, (RANGE[0], "2026-01-15T10:10:00Z"), ("2026-01-15T09:55:00Z", RANGE[1])])
def test_no_report_for_a_period_that_the_final_windows_do_not_cover(complete, period):
    assert snapshot(complete, period=period)["reconciliation"] is None


def test_a_gap_that_the_late_orders_do_not_explain_is_rejected(complete):
    save_late(complete, cents=39)
    with pytest.raises(ValueError, match="gap is 40 agorot.*add up to 39"):
        snapshot(complete)


def test_a_result_that_phase_c_did_not_report_is_rejected(complete):
    save(complete, [("metrics_1m", *MINUTE_2, 8, 10)], first_offset=50)
    with pytest.raises(ValueError, match="phase C did not report.*metrics_1m.*/8"):
        snapshot(complete)


@pytest.mark.parametrize("late, error", [({"run_id": "run-2"}, "run-2"), ({"minute": 9}, "before the late")])
def test_late_events_of_another_run_or_from_before_phase_b_are_rejected(complete, late, error):
    save_late(complete, **late)
    with pytest.raises(ValueError, match=error):
        snapshot(complete)
    assert not (complete / "snapshots").exists()


def test_a_repeated_delivery_changes_nothing(complete):
    first = snapshot(complete)
    save(complete, C_ROWS, first_offset=len(C_ROWS))
    second = snapshot(complete, "two")
    assert second["offsets"] != first["offsets"] and second["reconciliation"] == first["reconciliation"]


def test_the_totals_and_the_rows_are_from_the_same_moment(complete, monkeypatch):
    read = capture_module.read_final_rows

    def read_then_consumer_saves(*args):
        rows = read(*args)
        save(complete, [("metrics_1m", *MINUTE_2, 8, 10)], first_offset=50)
        return rows

    monkeypatch.setattr(capture_module, "read_final_rows", read_then_consumer_saves)
    assert snapshot(complete)["reconciliation"]["minute_cents"] == 550
