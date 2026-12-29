"""Freeze one question and its evidence in a JSON file that never changes."""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
from tempfile import TemporaryDirectory

from .availability import (build_availability, build_closing_receipt, build_history_records,
                           read_final_rows)
from .history import read_history_manifest, read_product_history
from .result_rows import utc_milliseconds

STREAM_PRODUCTS = [5, 6, 7, 8]
SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")


def read_request(path: Path) -> dict:
    """Return the manager's question. Its ID becomes a file name, so it may not contain a path."""
    request = json.loads(path.read_text(encoding="utf-8"))
    request = {name: request[name] for name in ("request_id", "question", "start", "end")}
    if not SAFE_ID.fullmatch(request["request_id"]):
        raise ValueError("Unsafe request_id")
    if not request["question"].strip():
        raise ValueError("Empty question")
    if utc_milliseconds(request["start"]) >= utc_milliseconds(request["end"]):
        raise ValueError("start must be before end")
    return request


def read_stream(database: Path, manifest: dict, start: str, end: str) -> tuple[list[dict], list[dict]]:
    """Return the final rows and the Kafka positions as they were at one single moment."""
    run_id = manifest["run_id"]
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")  # Both reads below see the same state, even if the consumer saves between them.
        rows = read_final_rows(db, run_id, start, end)
        offsets = [
            {"run_id": run_id, "topic": topic, "partition": partition, "next_offset": next_offset}
            for topic, partition, next_offset in db.execute(
                "SELECT topic, partition, next_offset FROM cursors WHERE run_id = ? ORDER BY topic", [run_id])]
    if {offset["topic"] for offset in offsets} != set(manifest["topics"].values()):
        raise ValueError(f"Run {run_id} has no saved position for every result topic")
    return rows, offsets


def publish(path: Path, content: bytes) -> None:
    """Make the whole file appear at once, and never replace an existing one."""
    path.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=path.parent) as directory:
        temporary = Path(directory) / path.name
        temporary.write_bytes(content)
        os.link(temporary, path)  # Unlike a rename, this fails on every system if path exists.


def capture(manifest_path: Path, manifest: dict, warehouse: Path, request_path: Path) -> Path:
    """Save everything the agents may read about one question, and return the file's path."""
    request, run_id, root = read_request(request_path), manifest["run_id"], manifest_path.resolve().parent
    if not SAFE_ID.fullmatch(run_id):
        raise ValueError("Unsafe run_id")
    period = {"start": request["start"], "end": request["end"]}
    rows, offsets = read_stream(root / "results.sqlite3", manifest, **period)
    captured_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    history = read_history_manifest(warehouse)
    phase_b = root / "results" / "B.json"
    snapshot = {
        # One request has one snapshot, so the request ID names it and a repeat cannot create another.
        "schema_version": 1, "run_id": run_id, "snapshot_id": request["request_id"], **request,
        "captured_at": captured_at, "history_version": history["history_version"],
        "offsets": offsets, "rows": rows,
        "products": build_history_records(read_product_history(warehouse, STREAM_PRODUCTS), history),
        "availability": build_availability(rows, run_id=run_id, topics=manifest["topics"],
                                           product_ids=STREAM_PRODUCTS, observed_at=captured_at, **period),
        "reconciliation": None,  # SHOPIL-66 calculates the gap between the windows.
        "source_evidence": [build_closing_receipt(run_id, json.loads(phase_b.read_text(encoding="utf-8")))]
                           if phase_b.exists() else [],
    }
    path = root / "snapshots" / f"{snapshot['snapshot_id']}.json"
    publish(path, json.dumps(snapshot, ensure_ascii=False, indent=2).encode("utf-8"))
    return path
