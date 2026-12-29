from contextlib import closing
import json
from pathlib import Path

import pytest

import data_access
from data_access.compare_phases import REFERENCE_NAMES, compare_run
from data_access.results import ResultConflict, initialize_cursors, open_results, save_result

TOPICS = {name: f"run-1-{name}" for name in REFERENCE_NAMES}


def result(product_id, minute=0, **changes):
    return {"window_start": f"2026-01-15T10:0{minute}:00.000Z", "window_end": f"2026-01-15T10:0{minute + 1}:00.000Z",
            "window_size_seconds": 60, "product_id": product_id, "order_count": 1, "order_amount_cents": 700,
            "review_count": 0, "negative_review_count": 0, "avg_rating": None, "negative_review_pct": None, **changes}


REVIEWED = result(5, review_count=7, negative_review_count=6, avg_rating=1.57, negative_review_pct=85.71)
FIRST = [("metrics_1m", REVIEWED), ("metrics_1m", result(6)), ("top2_1m", result(6, rank=1))]
LATER = [("metrics_1m", result(6, minute=1))]


@pytest.fixture
def run(tmp_path):
    """Phase A has no results, B closes the first minute, LATE changes nothing and C adds a minute."""
    (tmp_path / "manifest.json").write_text(json.dumps({"run_id": "run-1", "topics": TOPICS}))
    (tmp_path / "results").mkdir()
    by_phase = {}
    for phase, source, rows in (("A", 3, []), ("B", 4, FIRST), ("LATE", 5, FIRST), ("C", 6, FIRST + LATER)):
        by_phase[phase] = {"source_next_offset": source, **{
            name: [row for kind, row in rows if kind == result_type] for result_type, name in REFERENCE_NAMES.items()}}
        write_phase(tmp_path, phase, run_id="run-1", phase=phase, source_next_offset=source,
                    observed_keys=[[kind, row["window_start"], row["window_end"], row["product_id"]] for kind, row in rows],
                    sink_next_offsets={topic: sum(kind == result_type for kind, _ in rows)
                                       for result_type, topic in TOPICS.items()})
    (tmp_path / "reference.json").write_text(json.dumps({"expected_by_phase": by_phase}))
    return tmp_path


def write_phase(run, phase, /, **changes):
    path = run / "results" / f"{phase}.json"
    path.write_text(json.dumps({**(json.loads(path.read_text()) if path.exists() else {}), **changes}))


def store(run, rows):
    """Save rows the way the consumer does, each at the next offset of its topic."""
    with closing(open_results(run / "results.sqlite3")) as db:
        initialize_cursors(db, "run-1", list(TOPICS.values()), 0)
        for kind, row in rows:
            offset, = db.execute("SELECT next_offset FROM cursors WHERE topic = ?", [TOPICS[kind]]).fetchone()
            save_result(db, run_id="run-1", result_type=kind, row=row, topic=TOPICS[kind], partition=0, offset=offset)


def compare(run, seconds=0):
    return {report["phase"]: report for report in compare_run(run, run / "reference.json", seconds)}


def test_every_phase_matches_in_any_arrival_order(run):
    store(run, [*reversed(FIRST), *LATER])
    reports = compare(run)
    assert all(report["passed"] for report in reports.values())
    assert [sum(count["stored"] for count in report["rows"].values()) for report in reports.values()] == [0, 3, 3, 4]


@pytest.mark.parametrize("position, replacement, difference", [
    (1, result(7), [("missing", 6), ("unexpected", 7)]),
    (1, result(6, order_amount_cents=701), [("changed", 6, "order_amount_cents")]),
    (1, result(6, avg_rating=0.0), [("changed", 6, "avg_rating")]),
    (0, {**REVIEWED, "negative_review_pct": 85.72}, [("changed", 5, "negative_review_pct")]),
    (2, result(6, rank=2), [("changed", 6, "rank")]),
], ids=["other product", "one agora", "null became zero", "percentage", "rank"])
def test_wrong_result_is_found_although_the_count_is_right(run, position, replacement, difference):
    rows = [*FIRST, *LATER]
    rows[position] = (rows[position][0], replacement)
    store(run, rows)
    report = compare(run)["B"]
    assert not report["passed"]
    assert all(count["expected"] == count["stored"] for count in report["rows"].values())
    assert [(d["problem"], d["key"][3], *d.get("fields", ())) for d in report["differences"]] == difference


def test_average_and_percentage_are_compared_to_two_places(run):
    store(run, [("metrics_1m", {**REVIEWED, "avg_rating": 11 / 7, "negative_review_pct": 600 / 7}), *FIRST[1:], *LATER])
    assert compare(run)["B"]["passed"]


def test_identical_replay_is_not_a_difference(run):
    store(run, [*FIRST, FIRST[0], *LATER])
    for phase in ("LATE", "C"):  # Flink sent the first result again after LATE, so every position moved by one.
        write_phase(run, phase, sink_next_offsets={
            **dict.fromkeys(TOPICS.values(), 0), TOPICS["metrics_1m"]: 3 if phase == "LATE" else 4, TOPICS["top2_1m"]: 1})
    assert all(report["passed"] for report in compare(run).values())


def test_conflicting_result_is_reported(run):
    store(run, FIRST)
    with pytest.raises(ResultConflict):
        store(run, [("metrics_1m", result(6, order_amount_cents=900))])
    reports = compare(run)
    assert reports["B"]["passed"]
    assert {"problem": "conflict", "topic": TOPICS["metrics_1m"], "offsets": [1, 2]} in reports["C"]["differences"]


def test_unread_messages_time_out_with_the_missing_keys(run):
    store(run, FIRST)
    reports = compare(run, seconds=0.1)
    assert reports["B"]["passed"]  # No alert exists, and none is waited for.
    assert reports["C"]["consumer_behind"] == {TOPICS["metrics_1m"]: {"needed": 3, "saved": 2}}
    assert [(d["problem"], d["key"][1]) for d in reports["C"]["differences"]] == [("missing", "2026-01-15T10:01:00.000Z")]


def test_phase_file_must_agree_with_sqlite_and_the_source(run):
    store(run, [*FIRST, *LATER])
    write_phase(run, "B", observed_keys=[["alerts_1m", "2026-01-15 10:00:00", "2026-01-15 10:01:00", 5]])
    write_phase(run, "C", source_next_offset=7)
    reports = compare(run)
    assert [key[0] for key in reports["B"]["only_in_phase_file"]] == ["alerts_1m"]
    assert len(reports["B"]["only_in_sqlite"]) == 3
    assert reports["C"]["source_next_offset"] == {"expected": 6, "observed": 7}
    assert not reports["B"]["passed"] and not reports["C"]["passed"]


def test_phase_from_another_run_is_rejected(run):
    store(run, FIRST)
    write_phase(run, "A", run_id="run-2")
    with pytest.raises(ValueError, match="Expected phase A of run run-1"):
        compare(run)


def test_code_that_serves_the_agents_never_reads_the_answers():
    root = Path(data_access.__path__[0])
    for path in [*root.glob("*.py"), *(root.parent / "crew" / "src").rglob("*.py")]:
        if path.name != "compare_phases.py":
            text = path.read_text(encoding="utf-8")
            assert not any(word in text for word in ("compare_phases", "reference_checks", "expected_by_phase")), path
