"""Say which results exist and which are still missing, with an ID the agents can cite."""

from datetime import datetime, timedelta, timezone
import json
import sqlite3

from .result_rows import utc_milliseconds

# Only these are expected for every product. A missing alert or rank is normal, not a gap.
WINDOW_SECONDS = {"metrics_1m": 60, "metrics_5m": 300}
UNITS = {
    "order_count": "orders", "order_amount_cents": "agorot", "review_count": "reviews",
    "negative_review_count": "reviews", "avg_rating": "stars", "negative_review_pct": "percent",
}


def result_id(run_id: str, result_type: str, window_start: str, product_id: int) -> str:
    """The same result gets the same ID in every snapshot."""
    return f"{run_id}/{result_type}/{window_start}/{product_id}"


def read_final_rows(db: sqlite3.Connection, run_id: str, start: str, end: str) -> list[dict]:
    """Return this run's results whose whole window is inside the UTC range [start, end)."""
    rows = db.execute(
        "SELECT result_type, topic, partition, offset, payload FROM results "
        "WHERE run_id = ? AND window_start >= ? AND window_end <= ? "
        "ORDER BY result_type, window_start, product_id",
        [run_id, utc_milliseconds(start), utc_milliseconds(end)]).fetchall()
    return [{
        "evidence_id": result_id(run_id, result_type, row["window_start"], row["product_id"]),
        "run_id": run_id, "result_type": result_type, "source": topic, "topic": topic,
        "partition": partition, "offset": offset, "status": "final", "units": UNITS, **row,
    } for result_type, topic, partition, offset, payload in rows for row in [json.loads(payload)]]


def windows(start: str, end: str, seconds: int) -> list[tuple[str, str]]:
    """List the whole tumbling windows inside [start, end), aligned like Flink's."""
    first, last = (datetime.fromisoformat(utc_milliseconds(t)).timestamp() for t in (start, end))
    text = [utc_milliseconds(datetime.fromtimestamp(t, timezone.utc).isoformat())
            for t in range(int(-(-first // seconds)) * seconds, int(last) + 1, seconds)]
    return list(zip(text, text[1:]))


def build_availability(rows: list[dict], *, run_id: str, topics: dict[str, str],
                       product_ids: list[int], start: str, end: str, observed_at: str) -> list[dict]:
    """Return one final record per result, and no_final_result where a metric row is missing."""
    found = {}
    for row in rows:
        if row["run_id"] != run_id:
            raise ValueError(f"Result {row['evidence_id']} is not from run {run_id}")
        if (row["window_start"], row["window_end"]) not in windows(start, end, row["window_size_seconds"]):
            raise ValueError(f"Result {row['evidence_id']} is outside [{start}, {end})")
        found[row["result_type"], row["window_start"], row["window_end"], row["product_id"]] = row
    expected = {(result_type, *window, product_id)
                for result_type, seconds in WINDOW_SECONDS.items()
                for window in windows(start, end, seconds) for product_id in product_ids}
    records = []
    for key in sorted(expected | found.keys()):
        result_type, window_start, window_end, product_id = key
        record = {
            "evidence_id": "availability/" + result_id(run_id, result_type, window_start, product_id),
            "run_id": run_id, "source": "sqlite.results", "units": "availability",
            "result_type": result_type, "product_id": product_id,
            "window_start": window_start, "window_end": window_end,
            "status": "final" if key in found else "no_final_result",
            "observed_at": observed_at, "cursor_topic": topics[result_type],
        }
        if key in found:
            record["row_id"] = found[key]["evidence_id"]
        records.append(record)
    return records


def build_history_records(products: list[dict], manifest: dict) -> list[dict]:
    """Give each product's history an ID, units and the dates it covers.

    Revenue here is paid orders in ILS. Stream amounts are agorot with unknown payment status.
    """
    return [{
        "evidence_id": f"history/{product['product_id']}",
        "source": "marts.mart_product_reviews",
        "history_version": manifest["history_version"],
        "units": {"revenue": "ILS", "paid_orders": "orders", "review_count": "reviews",
                  "negative_reviews": "reviews", "avg_rating": "stars"},
        # Orders and reviews cover different dates, so one shared range would be wrong for one of them.
        "coverage": {name: manifest[name] for name in ("paid_orders", "reviews")},
        **product,
    } for product in products]


def build_closing_receipt(run_id: str, observation: dict) -> dict:
    """Record which results were already final when phase B was observed, before LATE was sent."""
    if (observation["run_id"], observation["phase"]) != (run_id, "B"):
        raise ValueError(f"Expected phase B of run {run_id}")
    keys = observation["observed_keys"]
    return {
        "evidence_id": f"observation/{run_id}/B", "run_id": run_id, "phase": "B",
        "source": "results/B.json", "units": "receipt", "observed_at": observation["observed_at"],
        "window_start": min(utc_milliseconds(key[1]) for key in keys),
        "window_end": max(utc_milliseconds(key[2]) for key in keys),
        "ids": [result_id(run_id, result_type, utc_milliseconds(start), product_id)
                for result_type, start, _, product_id in keys],
    }


def build_late_record(run_id: str, *, topic: str, partition: int, offset: int,
                      observed_at: str, event: dict) -> dict:
    """Keep one late source event as it was read from Kafka, with its position."""
    return {
        "evidence_id": f"source/{topic}/{partition}/{offset}", "run_id": run_id,
        "source": topic, "topic": topic, "partition": partition, "offset": offset,
        "observed_at": observed_at, "units": {"amount_cents": "agorot", "rating": "stars"},
        **event, "event_time": utc_milliseconds(event["event_time"]),
    }


def report_sources(rows: list[dict], *, run_id: str, start: str, end: str,
                   phases: dict[str, dict], source_evidence: list[dict]) -> list[str] | None:
    """Return the IDs a gap report must cite, or None while any proof is still missing.

    phases holds the published results/<phase>.json files. They say what to wait for, so an
    alert or window that should not exist is never waited for.
    """
    for record in [*rows, *source_evidence, *phases.values()]:
        if record["run_id"] != run_id:
            raise ValueError(f"Evidence from run {record['run_id']} in run {run_id}")
    if not {"B", "LATE", "C"} <= phases.keys():
        return None
    receipt = next((r for r in source_evidence if r.get("phase") == "B"), None)
    late = {r["offset"]: r for r in source_evidence if "event_id" in r}
    sent_late = range(phases["B"]["source_next_offset"], phases["LATE"]["source_next_offset"])
    start, end = utc_milliseconds(start), utc_milliseconds(end)
    required = {result_id(run_id, result_type, utc_milliseconds(first), product_id)
                for result_type, first, last, product_id in phases["C"]["observed_keys"]
                if start <= utc_milliseconds(first) and utc_milliseconds(last) <= end}
    found = {row["evidence_id"]: row["result_type"] for row in rows}
    if receipt is None or not set(sent_late) <= late.keys() or not required | set(receipt["ids"]) <= found.keys():
        return None
    # Both sides of the comparison must exist; a one-minute question has no five-minute total.
    if not set(WINDOW_SECONDS) <= {found[key] for key in required}:
        return None
    closed = datetime.fromisoformat(receipt["observed_at"])
    for record in [phases["LATE"], *(late[offset] for offset in sent_late)]:
        if datetime.fromisoformat(record["observed_at"]) <= closed:
            raise ValueError("Phase B must be observed before the late events")
    return [*sorted(key for key in required if found[key] in WINDOW_SECONDS),
            receipt["evidence_id"], *(late[offset]["evidence_id"] for offset in sent_late)]
