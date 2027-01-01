"""Explain with SQL why the one-minute and the five-minute totals of the same period differ."""

from .availability import WINDOW_SECONDS, report_sources, windows
from .result_rows import utc_milliseconds

# Each family is summed on its own. The windows overlap, so the two sums are compared and never added.
TOTALS = """
WITH totals AS (
    SELECT result_type, SUM(json_extract(payload, '$.order_amount_cents')) AS cents
    FROM results
    WHERE run_id = :run_id AND window_start >= :start AND window_end <= :end
      AND result_type IN ('metrics_1m', 'metrics_5m')
    GROUP BY result_type
)
SELECT minute.cents, five.cents, five.cents - minute.cents
FROM totals AS minute JOIN totals AS five
  ON minute.result_type = 'metrics_1m' AND five.result_type = 'metrics_5m'
"""


def bindings(run_id: str, start: str, end: str) -> dict:
    return {"run_id": run_id, "start": utc_milliseconds(start), "end": utc_milliseconds(end)}


def build_report(rows: list[dict], totals: tuple | None, *, run_id: str, start: str, end: str,
                 phases: dict[str, dict], source_evidence: list[dict]) -> dict | None:
    """Return the gap with the IDs that prove it, or None while a window or a proof is still missing.

    totals is what TOTALS returned in the same transaction as rows. Proof that contradicts itself raises.
    """
    source_ids = report_sources(rows, run_id=run_id, start=start, end=end,
                                phases=phases, source_evidence=source_evidence)
    five_minutes = {(row["window_start"], row["window_end"]) for row in rows if row["result_type"] == "metrics_5m"}
    # A longer question also holds open windows, so its totals would not cover the period they claim.
    if source_ids is None or five_minutes != set(windows(start, end, WINDOW_SECONDS["metrics_5m"])):
        return None
    if extra := {row["evidence_id"] for row in rows if row["result_type"] in WINDOW_SECONDS} - set(source_ids):
        raise ValueError(f"The totals include results that phase C did not report: {sorted(extra)}")
    minute_cents, five_minute_cents, delta_cents = totals
    late_cents = sum(event["amount_cents"] or 0 for event in source_evidence if "event_id" in event)
    if delta_cents != late_cents:
        raise ValueError(f"The gap is {delta_cents} agorot, but the late orders add up to {late_cents}")
    query = bindings(run_id, start, end)
    return {
        "evidence_id": f"reconciliation/{run_id}/{query['start']}/{query['end']}", "run_id": run_id,
        "source": "sqlite.results", "units": "agorot",
        "window_start": query["start"], "window_end": query["end"],
        "minute_cents": minute_cents, "five_minute_cents": five_minute_cents, "delta_cents": delta_cents,
        "source_ids": source_ids, "query": {"sql": TOTALS, "bindings": query},
    }
