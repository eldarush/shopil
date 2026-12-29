"""Store final Flink results and the Kafka reading position in SQLite."""

import json
from pathlib import Path
import sqlite3

from .result_rows import parse_result

SCHEMA = """
CREATE TABLE IF NOT EXISTS results (
    run_id TEXT NOT NULL,
    result_type TEXT NOT NULL,
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    product_id INTEGER NOT NULL,
    payload TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    PRIMARY KEY (run_id, result_type, window_start, window_end, product_id)
);
CREATE TABLE IF NOT EXISTS cursors (
    run_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition INTEGER NOT NULL,
    next_offset INTEGER NOT NULL,
    PRIMARY KEY (run_id, topic, partition)
);
CREATE TABLE IF NOT EXISTS conflicts (
    run_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition INTEGER NOT NULL,
    first_offset INTEGER NOT NULL,
    first_payload TEXT NOT NULL,
    offset INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (run_id, topic, partition, offset)
);
"""


class ResultConflict(ValueError):
    """Two different results arrived for the same run, type, window and product."""


def open_results(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode = WAL")  # A capture can read while the consumer keeps saving.
    db.executescript(SCHEMA)
    return db


def read_next_offset(db: sqlite3.Connection, run_id: str, topic: str, partition: int) -> int:
    """Return where to continue reading; a topic never read before starts at zero."""
    row = db.execute(
        "SELECT next_offset FROM cursors WHERE run_id = ? AND topic = ? AND partition = ?",
        [run_id, topic, partition]).fetchone()
    return row[0] if row else 0


def initialize_cursors(db: sqlite3.Connection, run_id: str, topics: list[str], partition: int) -> None:
    """Record a zero position for new topics, so a silent topic is still visible."""
    with db:
        db.executemany("INSERT OR IGNORE INTO cursors VALUES (?, ?, ?, 0)",
                       [(run_id, topic, partition) for topic in topics])


def save_result(db: sqlite3.Connection, *, run_id: str, result_type: str, row: dict,
                topic: str, partition: int, offset: int) -> None:
    """Save one result together with the position of the next message to read.

    An identical repeat keeps the first row and moves on. A different result for the same
    key is recorded in conflicts, and the position stays.
    """
    key = [run_id, result_type, row["window_start"], row["window_end"], row["product_id"]]
    payload = json.dumps(row, ensure_ascii=False, sort_keys=True)
    with db:  # One transaction: a crash between the writes keeps neither of them.
        db.execute("INSERT INTO results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                   [*key, payload, topic, partition, offset])
        first_offset, first_payload = db.execute(
            "SELECT offset, payload FROM results WHERE run_id = ? AND result_type = ? "
            "AND window_start = ? AND window_end = ? AND product_id = ?", key).fetchone()
        if payload == first_payload:
            db.execute(
                "INSERT INTO cursors VALUES (?, ?, ?, ?) ON CONFLICT (run_id, topic, partition) "
                "DO UPDATE SET next_offset = max(next_offset, excluded.next_offset)",
                [run_id, topic, partition, offset + 1])
        else:
            db.execute("INSERT OR IGNORE INTO conflicts VALUES (?, ?, ?, ?, ?, ?, ?)",
                       [run_id, topic, partition, first_offset, first_payload, offset, payload])
    if payload != first_payload:
        first = json.loads(first_payload)
        changed = {name: (first[name], row[name]) for name in row if first[name] != row[name]}
        raise ResultConflict(f"Offset {offset} contradicts offset {first_offset}: {changed}")


def store_message(db: sqlite3.Connection, *, run_id: str, topics: dict[str, str],
                  topic: str, partition: int, offset: int, value: bytes) -> None:
    """Check one Kafka message, then store it. A bad message raises and the position stays."""
    try:
        result_type, row = parse_result(topics, topic, value)
        save_result(db, run_id=run_id, result_type=result_type, row=row,
                    topic=topic, partition=partition, offset=offset)
    except Exception as error:
        error.add_note(f"Stopped at topic {topic}, partition {partition}, offset {offset}")
        raise
