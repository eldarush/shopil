"""Save SHOPIL-63 evidence: interrupt the real consumer process and compare it with a clean run."""

import argparse
from contextlib import closing, contextmanager
from datetime import UTC, datetime
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .result_rows import RESULT_TYPES
from .results import SCHEMA, open_results


def message(product_id: int, **changes) -> dict:
    """A hand-written result in Flink's JSON format, with orders but no reviews."""
    return {"window_start": "2026-01-15 10:00:00", "window_end": "2026-01-15 10:01:00",
            "window_size_seconds": 60, "product_id": product_id, "order_count": 1,
            "order_amount_cents": 500, "review_count": 0, "negative_review_count": 0,
            "avg_rating": None, "negative_review_pct": None, **changes}


FIRST = [("metrics_1m", message(6)), ("metrics_1m", message(7)), ("top2_1m", message(6, rank=1))]
WHILE_DOWN = [
    ("top2_1m", message(7, rank=2)),
    ("alerts_1m", message(5, review_count=4, negative_review_count=3, avg_rating=2.0,
                          negative_review_pct=75.0, alert_type="negative_reviews",
                          negative_review_threshold=3)),
]
BAD = ("metrics_1m", {key: value for key, value in message(8).items() if key != "product_id"})


class Run:
    def __init__(self, servers: str, directory: Path):
        self.id = f"shopil63-{uuid4().hex[:8]}"
        self.topics = {kind: f"{self.id}-{kind}" for kind in RESULT_TYPES}
        self.directory = directory
        self.manifest = directory / f"{self.id}.json"
        self.manifest.write_text(json.dumps({
            "schema_version": 1, "run_id": self.id, "bootstrap_servers": servers,
            "topics": self.topics}), encoding="utf-8")
        self.producer = Producer({"bootstrap.servers": servers})
        self.process = None

    def send(self, messages: list) -> None:
        for kind, row in messages:
            self.producer.produce(self.topics[kind], json.dumps(row).encode())
        if self.producer.flush(30):
            raise TimeoutError("Kafka did not accept the test messages")

    def start(self) -> None:
        self.process = subprocess.Popen(
            [sys.executable, "-m", "data_access.evidence_cli", "consume", "--manifest", str(self.manifest)],
            stderr=subprocess.PIPE, encoding="utf-8")

    def kill(self) -> None:
        if self.process and self.process.poll() is None:
            self.process.kill()
            self.process.communicate()

    def failure(self) -> dict:
        """Wait for the consumer to stop by itself and return its exit code and position."""
        _, errors = self.process.communicate(timeout=60)
        stopped = [line.replace(self.id, "RUN") for line in errors.splitlines()
                   if line.startswith("Stopped at")]
        return {"exit_code": self.process.returncode, "stopped_at": stopped,
                "simulated": "simulated failure" in errors}

    def state(self) -> dict:
        with closing(open_results(self.directory / "results.sqlite3")) as db:
            rows = db.execute("SELECT result_type, partition, offset, payload FROM results "
                              "WHERE run_id = ? ORDER BY result_type, offset", [self.id]).fetchall()
            cursors = dict(db.execute("SELECT topic, next_offset FROM cursors WHERE run_id = ?", [self.id]))
        return {"rows": [{"result_type": kind, "partition": partition, "offset": offset,
                          "payload": json.loads(payload)} for kind, partition, offset, payload in rows],
                "next_offsets": {kind: cursors.get(topic) for kind, topic in self.topics.items()}}

    def wait(self, rows: int, **positions: int) -> dict:
        """Wait until the consumer is ready, with this many rows and at least these positions."""
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(self.process.communicate()[1])
            ready = self.directory / "consumer-ready.json"
            if ready.exists():
                state = self.state()
                if len(state["rows"]) >= rows and all(
                        state["next_offsets"][kind] >= position for kind, position in positions.items()):
                    return state
            time.sleep(0.1)
        raise TimeoutError(f"Consumer did not store {rows} rows")


@contextmanager
def disposable_topics(servers: str, *runs: Run):
    """Create every topic of these runs, then stop their consumers and delete the topics."""
    admin = AdminClient({"bootstrap.servers": servers})
    names = [name for run in runs for name in run.topics.values()]
    for created in admin.create_topics([NewTopic(name, 1, 1) for name in names]).values():
        created.result()
    try:
        yield
    finally:
        for run in runs:
            run.kill()
        for deleted in admin.delete_topics(names).values():
            deleted.result()


def save_evidence(output: Path, comparisons: dict, details: dict, **files) -> bool:
    """Write expected and actual values, with one JSON file for each extra item."""
    checks = {name: {"expected": expected, "actual": actual, "passed": expected == actual}
              for name, (expected, actual) in comparisons.items()}
    passed = all(check["passed"] for check in checks.values())
    report = {"created_at": datetime.now(UTC).isoformat(timespec="seconds"), **details,
              "checks": checks, "passed": passed}
    output.mkdir(parents=True)
    for name, value in {"checks": report, **files}.items():
        (output / f"{name}.json").write_text(
            json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    for name, check in checks.items():
        print("PASS" if check["passed"] else "FAIL", name)
    return passed


def verify(servers: str, output: Path) -> bool:
    if output.exists():
        raise FileExistsError(f"Evidence is never overwritten: {output}")
    with TemporaryDirectory() as directory:
        interrupted, clean = Run(servers, Path(directory)), Run(servers, Path(directory))
        with disposable_topics(servers, interrupted, clean):
            transcript = {}
            interrupted.start()
            transcript["1 started, nothing sent"] = interrupted.wait(0)
            interrupted.send(FIRST)
            transcript["2 three results sent"] = interrupted.wait(3)
            interrupted.kill()
            interrupted.send(WHILE_DOWN)
            transcript["3 process killed, two more sent"] = interrupted.state()

            with closing(open_results(Path(directory) / "results.sqlite3")) as db:
                db.execute("CREATE TRIGGER fail BEFORE INSERT ON cursors WHEN NEW.next_offset > 0 "
                           "BEGIN SELECT RAISE(ABORT, 'simulated failure'); END")
            interrupted.start()
            write_failure = interrupted.failure()
            transcript["4 position write failed after the result write"] = interrupted.state()
            with closing(open_results(Path(directory) / "results.sqlite3")) as db:
                db.execute("DROP TRIGGER fail")

            interrupted.start()
            transcript["5 restarted"] = interrupted.wait(5)
            interrupted.send([BAD])
            bad_message = interrupted.failure()
            transcript["6 malformed message sent"] = interrupted.state()

            clean.start()
            clean.send(FIRST + WHILE_DOWN)
            transcript["7 second run, no interruption"] = clean.wait(5)
            clean.kill()
            transcript["8 first run after the second"] = interrupted.state()

    states = list(transcript.values())
    comparisons = {
        "silent_topics_start_at_zero": (dict.fromkeys(RESULT_TYPES, 0), states[0]["next_offsets"]),
        "killed_process_keeps_saved_results": (states[1], states[2]),
        "failed_write_stops": (
            {"exit_code": 1, "simulated": True},
            {key: write_failure[key] for key in ("exit_code", "simulated")}),
        "failed_write_changes_nothing": (states[2], states[3]),
        "restart_matches_uninterrupted_run": (states[6], states[4]),
        "restart_positions": (
            {"metrics_1m": 2, "metrics_5m": 0, "top2_1m": 2, "alerts_1m": 1}, states[4]["next_offsets"]),
        "malformed_message_stops": (
            {"exit_code": 1, "stopped_at": ["Stopped at topic RUN-metrics_1m, partition 0, offset 2"],
             "simulated": False}, bad_message),
        "malformed_message_changes_nothing": (states[4], states[5]),
        "second_run_does_not_change_first": (states[5], states[7]),
    }
    passed = save_evidence(output, comparisons, {
        "ticket": "SHOPIL-63",
        "command": "uv run --project data_access --locked python -m data_access.verify_consumer"
                   " --bootstrap-servers SERVERS --output OUTPUT",
        "inputs": {"first": FIRST, "while_down": WHILE_DOWN, "malformed": BAD},
        "limitations": [
            "Kafka and the consumer process are real. The messages are hand-written, not Flink output.",
            "The failed write is simulated with a SQLite trigger.",
        ],
    }, transcript=transcript)
    (output / "schema.sql").write_text(SCHEMA.lstrip(), encoding="utf-8")
    return passed


def main(verify=verify, description=__doc__):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--bootstrap-servers", required=True, help="A disposable Kafka broker")
    parser.add_argument("--output", type=Path, required=True, help="New directory, such as Output/RUN_ID")
    args = parser.parse_args()
    sys.exit(0 if verify(args.bootstrap_servers, args.output) else 1)


if __name__ == "__main__":
    main()
