from contextlib import closing
import json
from pathlib import Path
import sys

import duckdb
import pytest

from data_access import capture as capture_module, evidence_cli
from data_access.results import initialize_cursors, open_results, save_result

TOPICS = {name: f"run-1-{name}" for name in ("metrics_1m", "metrics_5m", "top2_1m", "alerts_1m")}
MANIFEST = {"schema_version": 1, "run_id": "run-1", "topics": TOPICS}
FIRST_MINUTE = ("2026-01-15T10:00:00Z", "2026-01-15T10:01:00Z")


@pytest.fixture
def run(tmp_path):
    """A run directory with a manifest, a small mart and an empty result store."""
    (tmp_path / "manifest.json").write_text(json.dumps(MANIFEST), encoding="utf-8")
    with duckdb.connect(str(tmp_path / "mart.duckdb")) as mart:
        mart.execute("CREATE SCHEMA marts; CREATE SCHEMA staging")
        mart.execute("""
            CREATE TABLE marts.mart_product_reviews AS
            SELECT i AS product_id, 'name' AS product_name, 'home' AS category, 2 AS review_count,
                   3.5::DOUBLE AS avg_rating, 1 AS negative_reviews, 4 AS paid_orders, 100.10::DECIMAL(10, 2) AS revenue
            FROM range(5, 9) AS t(i)""")
        mart.execute("CREATE TABLE marts.fct_orders AS SELECT 'paid' AS status, DATE '2025-01-02' AS order_date")
        mart.execute("CREATE TABLE staging.stg_reviews AS SELECT TIMESTAMPTZ '2025-01-03 23:30:00+00' AS created_at")
    with closing(open_results(tmp_path / "results.sqlite3")) as db:
        initialize_cursors(db, "run-1", list(TOPICS.values()), 0)
    return tmp_path


def save(run, offset, product_id, run_id="run-1"):
    """Two orders and no reviews between 10:00 and 10:01, saved the way the consumer does."""
    with closing(open_results(run / "results.sqlite3")) as db:
        save_result(db, run_id=run_id, result_type="metrics_1m", topic=TOPICS["metrics_1m"],
                    partition=0, offset=offset, row={
                        "window_start": "2026-01-15T10:00:00.000Z", "window_end": "2026-01-15T10:01:00.000Z",
                        "window_size_seconds": 60, "product_id": product_id, "order_count": 2,
                        "order_amount_cents": 10000, "review_count": 0, "negative_review_count": 0,
                        "avg_rating": None, "negative_review_pct": None})


def ask(run, request_id, period=FIRST_MINUTE):
    request = {"request_id": request_id, "question": "מה קרה?", "start": period[0], "end": period[1]}
    (run / "request.json").write_text(json.dumps(request), encoding="utf-8")
    return capture_module.capture(run / "manifest.json", MANIFEST, run / "mart.duckdb", run / "request.json")


def state(path):
    """Return the captured products and the position of the topic they came from."""
    snapshot = json.loads(path.read_bytes())
    offsets = {offset["topic"]: offset["next_offset"] for offset in snapshot["offsets"]}
    return [row["product_id"] for row in snapshot["rows"]], offsets[TOPICS["metrics_1m"]]


def test_result_saved_between_the_two_reads_waits_for_the_next_snapshot(run, monkeypatch):
    save(run, 0, 5)
    read = capture_module.read_final_rows

    def read_then_consumer_saves(*args):
        rows = read(*args)
        save(run, 1, 6)
        return rows

    monkeypatch.setattr(capture_module, "read_final_rows", read_then_consumer_saves)
    assert state(ask(run, "one")) == ([5], 1)
    monkeypatch.undo()
    assert state(ask(run, "two")) == ([5, 6], 2)


def test_snapshot_holds_the_question_and_every_section(run):
    save(run, 0, 6)
    save(run, 0, 7, run_id="run-2")
    path = ask(run, "one")
    snapshot = json.loads(path.read_bytes())
    assert set(snapshot) == {
        "schema_version", "run_id", "request_id", "snapshot_id", "question", "start", "end", "captured_at",
        "history_version", "offsets", "rows", "products", "availability", "reconciliation", "source_evidence"}
    assert (snapshot["request_id"], snapshot["question"], snapshot["start"], snapshot["end"]) == (
        "one", "מה קרה?", *FIRST_MINUTE)
    assert path == run / "snapshots" / f"{snapshot['snapshot_id']}.json"
    assert {offset["topic"] for offset in snapshot["offsets"]} == set(TOPICS.values())
    assert [(row["product_id"], row["review_count"], row["avg_rating"]) for row in snapshot["rows"]] == [(6, 0, None)]
    assert [product["product_id"] for product in snapshot["products"]] == [5, 6, 7, 8]
    assert [record["status"] for record in snapshot["availability"]] == [
        "no_final_result", "final", "no_final_result", "no_final_result"]
    assert (snapshot["reconciliation"], snapshot["source_evidence"]) == (None, [])


def test_open_minute_is_captured_without_rows(run):
    save(run, 0, 6)
    snapshot = json.loads(ask(run, "one", ("2026-01-15T10:05:00Z", "2026-01-15T10:06:00Z")).read_bytes())
    assert snapshot["rows"] == []
    assert [record["status"] for record in snapshot["availability"]] == ["no_final_result"] * 4


def test_published_snapshot_is_never_replaced(run):
    save(run, 0, 5)
    first = ask(run, "one")
    content = first.read_bytes()
    save(run, 1, 6)
    with pytest.raises(FileExistsError):
        ask(run, "one")
    assert ask(run, "two") != first  # The same text with a new request ID.
    assert first.read_bytes() == content
    assert len(list((run / "snapshots").iterdir())) == 2


@pytest.mark.parametrize("request_id", ["../one", "a/b", "a\\b", "C:one", "", "one\n", "א", "x" * 129])
def test_unsafe_request_id_writes_nothing(run, request_id):
    with pytest.raises(ValueError, match="Unsafe request_id"):
        ask(run, request_id)
    assert not (run / "snapshots").exists()


def test_run_without_saved_positions_is_rejected(run):
    with closing(open_results(run / "results.sqlite3")) as db, db:
        db.execute("DELETE FROM cursors WHERE topic = ?", [TOPICS["alerts_1m"]])
    with pytest.raises(ValueError, match="no saved position"):
        ask(run, "one")


def test_phase_b_receipt_is_attached_only_from_this_run(run):
    observation = {"run_id": "run-1", "phase": "B", "observed_at": "2026-01-15T10:07:00Z", "observed_keys": [
        ["metrics_1m", *FIRST_MINUTE, 5]]}
    (run / "results").mkdir()
    (run / "results" / "B.json").write_text(json.dumps(observation), encoding="utf-8")
    save(run, 0, 5)
    snapshot = json.loads(ask(run, "one").read_bytes())
    assert snapshot["source_evidence"][0]["ids"] == [snapshot["rows"][0]["evidence_id"]]
    (run / "results" / "B.json").write_text(json.dumps({**observation, "run_id": "run-2"}), encoding="utf-8")
    with pytest.raises(ValueError, match="Expected phase B of run run-1"):
        ask(run, "two")


def test_command_prints_only_the_path(run, monkeypatch, capsys):
    path = ask(run, "one")
    path.unlink()
    monkeypatch.setattr(sys, "argv", ["evidence_cli", "capture", "--manifest", str(run / "manifest.json"),
                                      "--warehouse", str(run / "mart.duckdb"), "--request", str(run / "request.json")])
    evidence_cli.main()
    assert Path(capsys.readouterr().out.strip()) == path and path.is_absolute()
