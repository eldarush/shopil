"""Rebuild expected claims from frozen rows, independently of the language model."""

from .evidence import facts, utc
from .models import Finding

METRICS = {
    "order_amount_cents": "agorot",
    "order_count": "orders",
    "review_count": "reviews",
    "negative_review_count": "reviews",
    "avg_rating": "stars",
    "negative_review_pct": "percent",
    "rank": "rank",
    "alert_type": "alert",
    "revenue": "ILS",
    "paid_revenue": "ILS",
    "paid_orders": "orders",
    "negative_reviews": "reviews",
    "status": "availability",
    "delta_cents": "agorot",
    "minute_cents": "agorot",
    "five_minute_cents": "agorot",
    "event_id": "event",
    "amount_cents": "agorot",
    "observed_at": "UTC",
}


def findings(row):
    start = row.get("window_start", row.get("time_start", row.get("event_time")))
    end = row.get("window_end", row.get("time_end"))
    bounds = f"[{start},{end})" if end else start or "history"
    for name, unit in METRICS.items():
        if name in row:
            units = row["units"]
            yield Finding(
                product_id=row.get("product_id"),
                source=row["source"],
                window=bounds,
                metric=name,
                value=row[name],
                unit=units.get(name, unit) if isinstance(units, dict) else unit,
                evidence_ids=[row["evidence_id"]],
            )


def scoped(row, data):
    if "event_time" in row:
        return utc(data["start"]) <= utc(row["event_time"]) < utc(data["end"])
    if row.get("phase") == "B" and "window_start" not in row:
        return True  # Observation receipt, not an event-time amount.
    return (
        "window_start" in row
        and utc(data["start"]) <= utc(row["window_start"])
        and utc(row["window_end"]) <= utc(data["end"])
    )


def read_sources(task, data):
    evidence, history = task.agent.tools
    sid = data["snapshot_id"]
    stream = evidence.run(snapshot_id=sid)
    products = history.run(
        snapshot_id=sid, product_ids=[p["product_id"] for p in data["products"]]
    )
    return stream["records"] + products["records"]


def check(snapshot, attempt, receipts, result):
    data = snapshot.data
    sid = data["snapshot_id"]
    if result.plan.snapshot_id != sid or result.report.snapshot_id != sid:
        raise ValueError("snapshot mismatch")
    index = {r["evidence_id"]: (f, r) for f, r in facts(data)}
    stream = {k for k, (f, _) in index.items() if f != "products"}
    history = index.keys() - stream
    seen = {}
    for r in receipts:
        role = r["task"]
        if (
            r["agent"] != role
            or r["attempt"] != attempt
            or r["snapshot_id"] != sid
            or r["parameters"]["snapshot_id"] != sid
            or r["digest"] != snapshot.digest
            or r["run_id"] != data["run_id"]
        ):
            raise ValueError("borrowed receipt")
        key = (role, r["tool"])
        if role not in ("Analyst", "Critic") or r["tool"] not in (
            "read_evidence",
            "read_product_context",
        ):
            raise ValueError("unexpected receipt")
        expected = {"read_evidence": stream, "read_product_context": history}[r["tool"]]
        if key in seen or set(r["returned_ids"]) != expected:
            raise ValueError(f"incomplete {key} read")
        seen[key] = expected
    for role in ("Analyst", "Critic"):
        for tool in ("read_evidence", "read_product_context"):
            if (role, tool) not in seen:
                raise ValueError(f"missing {role} {tool}")
    for claim in result.report.findings:
        for key in claim.evidence_ids:
            if (
                key not in index
                or claim.model_copy(update={"evidence_ids": [key]})
                not in list(findings(index[key][1]))
                or (index[key][0] != "products" and not scoped(index[key][1], data))
            ):
                raise ValueError(
                    f"{key} verify {claim.metric}={claim.value} {claim.unit} against source, scope and units"
                )
    for rec in result.plan.recommendations:
        direct = False
        cited = []
        for key in rec.evidence_ids:
            if key not in index:
                raise ValueError(f"unknown citation {key}")
            family, row = index[key]
            cited.append((family, row))
            if family != "products" and not scoped(row, data):
                raise ValueError(f"window outside question {key}")
            if family == "reconciliation":
                continue
            if family == "source_evidence":
                # A store-wide SQL delta may cite an order from a different
                # product (s017 is product 7, whereas the alert is product 5).
                if row.get("product_id") not in (None, rec.product_id):
                    report = data["reconciliation"]
                    if not (
                        report
                        and report["evidence_id"] in rec.evidence_ids
                        and key in report["source_ids"]
                        and row.get("event_id")
                        and scoped(
                            row,
                            {
                                "start": report["window_start"],
                                "end": report["window_end"],
                            },
                        )
                    ):
                        raise ValueError(f"wrong source product {key}")
                continue
            if row.get("product_id") != rec.product_id and family != "top2_1m":
                raise ValueError(f"wrong product {key}")
            direct |= family != "products" and row.get("product_id") == rec.product_id
        for family, row in cited:
            if (
                family == "top2_1m"
                and row["product_id"] != rec.product_id
                and not any(
                    f == "top2_1m"
                    and other["product_id"] == rec.product_id
                    and utc(other["window_start"]) == utc(row["window_start"])
                    and other["order_amount_cents"] == row["order_amount_cents"]
                    for f, other in cited
                )
            ):
                raise ValueError("uncorroborated tie")
        if not direct:
            raise ValueError("no direct evidence for product")
    return sorted(index)
