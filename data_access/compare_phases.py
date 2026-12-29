"""Compare the stored Flink results of every phase with the reference file.

For checking a finished run only. Nothing that serves the agents may import this module.
"""

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
import time

from .result_rows import RESULT_TYPES, utc_milliseconds

PHASES = ("A", "B", "LATE", "C")
REFERENCE_NAMES = {"metrics_1m": "minute_windows", "metrics_5m": "five_minute_windows",
                   "top2_1m": "top2", "alerts_1m": "alerts"}


def row_key(result_type: str, row: dict) -> tuple:
    return result_type, row["window_start"], row["window_end"], row["product_id"]


def read_expected(reference: dict, phase: str) -> dict[tuple, dict]:
    """Return the rows that must exist after this phase, by key."""
    rows = [(result_type, RESULT_TYPES[result_type].model_validate(row).model_dump())
            for result_type, name in REFERENCE_NAMES.items()
            for row in reference["expected_by_phase"][phase][name]]
    return {row_key(result_type, row): row for result_type, row in rows}


def read_stored(db: sqlite3.Connection, run_id: str, positions: dict[str, int]) -> tuple[dict, list[dict]]:
    """Return the rows and conflicts that had arrived when each topic reached its given position."""
    stored, conflicts = {}, []
    for topic, position in positions.items():
        for result_type, payload in db.execute(
                "SELECT result_type, payload FROM results WHERE run_id = ? AND topic = ? AND offset < ?",
                [run_id, topic, position]):
            row = json.loads(payload)
            stored[row_key(result_type, row)] = row
        conflicts += [{"problem": "conflict", "topic": topic, "offsets": list(offsets)} for offsets in db.execute(
            "SELECT first_offset, offset FROM conflicts WHERE run_id = ? AND topic = ? AND offset < ?",
            [run_id, topic, position])]
    return stored, conflicts


def find_differences(expected: dict[tuple, dict], stored: dict[tuple, dict]) -> list[dict]:
    """List missing keys, extra keys and changed fields. Arrival order never matters."""
    def rounded(value):  # Only the average and the percentage are floats.
        return round(value, 2) if isinstance(value, float) else value

    differences = []
    for key in sorted(expected.keys() | stored.keys()):
        if key not in stored:
            differences.append({"problem": "missing", "key": list(key)})
        elif key not in expected:
            differences.append({"problem": "unexpected", "key": list(key)})
        else:
            fields = {name: {"expected": value, "stored": stored[key][name]}
                      for name, value in expected[key].items() if rounded(value) != rounded(stored[key][name])}
            if fields:
                differences.append({"problem": "changed", "key": list(key), "fields": fields})
    return differences


def find_lag(db: sqlite3.Connection, run_id: str, positions: dict[str, int], seconds: float) -> dict:
    """Wait until the consumer has read every message Flink published; return the topics it has not.

    Waiting for positions, never for a specific row, cannot get stuck on an alert that should not exist.
    """
    deadline = time.monotonic() + seconds
    while True:
        saved = dict(db.execute("SELECT topic, next_offset FROM cursors WHERE run_id = ?", [run_id]))
        behind = {topic: {"needed": position, "saved": saved.get(topic, 0)}
                  for topic, position in positions.items() if saved.get(topic, 0) < position}
        if not behind or time.monotonic() >= deadline:
            return behind
        time.sleep(0.2)


def compare_phase(db: sqlite3.Connection, manifest: dict, observation: dict, reference: dict,
                  phase: str, seconds: float = 0) -> dict:
    """Compare one published results/<phase>.json and the rows behind it with the reference."""
    run_id, positions = manifest["run_id"], observation["sink_next_offsets"]
    if (observation["run_id"], observation["phase"]) != (run_id, phase):
        raise ValueError(f"Expected phase {phase} of run {run_id}")
    if set(positions) != set(manifest["topics"].values()):
        raise ValueError(f"Phase {phase} needs a position for each of the four result topics")
    behind = find_lag(db, run_id, positions, seconds)
    expected = read_expected(reference, phase)
    stored, conflicts = read_stored(db, run_id, positions)
    announced = {(result_type, utc_milliseconds(start), utc_milliseconds(end), product_id)
                 for result_type, start, end, product_id in observation["observed_keys"]}
    source = {"expected": reference["expected_by_phase"][phase]["source_next_offset"],
              "observed": observation["source_next_offset"]}
    report = {
        "phase": phase, "source_next_offset": source, "consumer_behind": behind,
        "rows": {result_type: {"expected": sum(key[0] == result_type for key in expected),
                               "stored": sum(key[0] == result_type for key in stored)}
                 for result_type in REFERENCE_NAMES},
        "differences": find_differences(expected, stored) + conflicts,
        # The phase file and SQLite read Kafka separately, so they must agree on what was closed.
        "only_in_phase_file": [list(key) for key in sorted(announced - stored.keys())],
        "only_in_sqlite": [list(key) for key in sorted(stored.keys() - announced)],
    }
    report["passed"] = source["expected"] == source["observed"] and not any(
        report[name] for name in ("consumer_behind", "differences", "only_in_phase_file", "only_in_sqlite"))
    return report


def compare_run(run: Path, reference_path: Path, seconds: float = 0) -> list[dict]:
    def read(path):
        return json.loads(path.read_text(encoding="utf-8"))

    manifest, reference = read(run / "manifest.json"), read(reference_path)
    with closing(sqlite3.connect((run / "results.sqlite3").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return [compare_phase(db, manifest, read(run / "results" / f"{phase}.json"), reference, phase, seconds)
                for phase in PHASES]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path, help="Run directory with manifest.json, results/ and results.sqlite3")
    parser.add_argument("--reference", type=Path, required=True, help="shopil_reference_checks.json")
    parser.add_argument("--output", type=Path, required=True, help="New JSON file for the differences")
    parser.add_argument("--wait", type=float, default=0, help="Seconds each phase may wait for the consumer")
    args = parser.parse_args()
    reports = compare_run(args.run, args.reference, args.wait)
    with args.output.open("x", encoding="utf-8") as file:
        json.dump(reports, file, ensure_ascii=False, indent=2)
    for report in reports:
        print("PASS" if report["passed"] else "FAIL", report["phase"],
              "/".join(str(count["stored"]) for count in report["rows"].values()))
    sys.exit(not all(report["passed"] for report in reports))


if __name__ == "__main__":
    main()
