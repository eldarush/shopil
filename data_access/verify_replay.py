"""Save SHOPIL-64 evidence: repeat and contradict results through a real Kafka broker."""

from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .results import open_results
from .verify_consumer import Run, disposable_topics, main, message, save_evidence

ORIGINAL = [("metrics_1m", message(6)), ("metrics_1m", message(7)), ("top2_1m", message(7, rank=1))]
REPEAT = ORIGINAL[1:]
CONFLICT = ("metrics_1m", message(7, order_amount_cents=900))


def conflicts(directory: Path, run_id: str) -> list[dict]:
    with closing(open_results(directory / "results.sqlite3")) as db:
        cursor = db.execute(
            "SELECT partition, first_offset, json_extract(first_payload, '$.order_amount_cents') "
            "AS first_cents, offset, json_extract(payload, '$.order_amount_cents') AS cents "
            "FROM conflicts WHERE run_id = ?", [run_id])
        return [dict(zip([column[0] for column in cursor.description], row)) for row in cursor]


def verify(servers: str, output: Path) -> bool:
    if output.exists():
        raise FileExistsError(f"Evidence is never overwritten: {output}")
    with TemporaryDirectory() as name:
        directory = Path(name)
        run, other = Run(servers, directory), Run(servers, directory)
        with disposable_topics(servers, run, other):
            run.start()
            run.send(ORIGINAL)
            original = run.wait(3)
            run.send(REPEAT)
            repeated = run.wait(3, metrics_1m=3, top2_1m=2)

            # Simulated loss of the saved position: Kafka delivers the same offsets again.
            run.kill()
            with closing(open_results(directory / "results.sqlite3")) as db, db:
                db.execute("UPDATE cursors SET next_offset = 0 WHERE run_id = ?", [run.id])
            run.start()
            reread = run.wait(3, metrics_1m=3, top2_1m=2)

            run.send([CONFLICT])
            stopped = run.failure()
            conflicted, recorded = run.state(), conflicts(directory, run.id)
            run.start()
            stopped_again = run.failure()
            restarted, recorded_again = run.state(), conflicts(directory, run.id)

            other.start()
            other.send([CONFLICT])
            separate = other.wait(1)
            after_other = run.state()

    stop = {"exit_code": 1, "simulated": False,
            "stopped_at": ["Stopped at topic RUN-metrics_1m, partition 0, offset 3"]}
    conflict = [{"partition": 0, "first_offset": 1, "first_cents": 500, "offset": 3, "cents": 900}]
    return save_evidence(output, {
        "identical_repeat_adds_no_rows": (original["rows"], repeated["rows"]),
        "identical_repeat_moves_position": (
            {"metrics_1m": 3, "metrics_5m": 0, "top2_1m": 2, "alerts_1m": 0}, repeated["next_offsets"]),
        "same_offsets_read_again": (repeated, reread),
        "conflict_stops": (stop, stopped),
        "conflict_keeps_rows_and_position": (reread, conflicted),
        "conflict_records_both_versions": (conflict, recorded),
        "restart_stops_at_same_conflict": (stop, stopped_again),
        "restart_changes_nothing": ([conflicted, conflict], [restarted, recorded_again]),
        "other_run_may_store_the_other_value": (
            [900], [row["payload"]["order_amount_cents"] for row in separate["rows"]]),
        "other_run_does_not_change_first": (restarted, after_other),
    }, {
        "ticket": "SHOPIL-64",
        "command": "uv run --project data_access --locked python -m data_access.verify_replay"
                   " --bootstrap-servers SERVERS --output OUTPUT",
        "inputs": {"original": ORIGINAL, "repeat": REPEAT, "conflict": CONFLICT},
        "limitations": [
            "Kafka and the consumer process are real. The messages are hand-written, not Flink output.",
            "Reading the same offsets again is simulated by resetting the saved position.",
        ],
    }, rows={"before": original, "after_repeat": repeated, "after_conflict": conflicted},
       conflicts=recorded)


if __name__ == "__main__":
    main(verify, __doc__)
