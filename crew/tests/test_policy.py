import pytest

from shopil_crew.evidence import facts
from shopil_crew.policy import choices, plan_for, verify_plan


def records(d):
    return [{"family": family, **row} for family, row in facts(d)]


def test_priority_and_tie(data):
    for row in data["rows"]:
        row.update(order_amount_cents=10000)
        if row["product_id"] == 5:
            row.update(negative_review_count=4, review_count=5)
    rows = records(data)
    plan = plan_for(data, rows, [(5, "high", "review")])
    verify_plan(data, rows, plan)
    reason = plan.recommendations[0].rationale
    assert all(
        s in reason
        for s in ("4 ביקורות שליליות מתוך 5", "מזהה מוצר נמוך", "₪100.00", "מוצר 6")
    )
    print(plan.model_dump_json())
    with pytest.raises(ValueError, match="units"):
        verify_plan(data, rows, plan.model_copy(update={"summary": "יש רווח"}))
    data["start"] = "2026-01-15T10:01:00Z"
    data["end"] = "2026-01-15T10:02:00Z"
    assert 5 not in choices(data, rows)


@pytest.mark.parametrize("amount,rank", [(0, 1), (10000, 2)])
def test_monitor(data, amount, rank):
    rows = [r for r in records(data) if r["family"] != "alerts_1m"]
    for row in rows:
        if row.get("rank"):
            row.update(rank=rank, order_amount_cents=amount)
    plan = plan_for(data, rows, [(5, "monitor", "watch"), (6, "monitor", "watch")])
    print(plan.model_dump_json())
    assert "אין דירוג" in plan.recommendations[1].rationale
    assert "9.90" in plan.recommendations[1].rationale
    with pytest.raises(ValueError, match="priority"):
        plan_for(data, rows, [(5, "high", "review")])


def test_normalized_utc_joins_and_labels(data):
    rows = records(data)
    for r in rows:
        if r["family"] == "alerts_1m":
            r["window_start"] = "2026-01-15T10:00:00Z"
        if r["family"] == "top2_1m":
            r["window_start"] = "2026-01-15T10:00:00+00:00"
    rec = plan_for(data, rows, [(5, "high", "review")]).recommendations[0]
    assert "top2_1m-5" in rec.evidence_ids
    assert "2026-01-15T10:00:00Z (כולל)" in rec.rationale
    assert "2026-01-15T10:01:00Z (לא כולל)" in rec.rationale


def test_equal_sql_totals_without_late_event():
    import json
    from pathlib import Path

    data = json.loads(
        (Path(__file__).parent / "fixtures" / "synthetic-2.json").read_bytes()
    )
    data["reconciliation"].update(five_minute_cents=1625, delta_cents=0)
    data["reconciliation"]["source_ids"].remove("late")
    data["source_evidence"] = data["source_evidence"][:1]
    plan = plan_for(data, records(data), [(5, "high", "review")])
    rec = plan.recommendations[0]
    assert "סכומים זהים" in rec.rationale and "gap" in rec.evidence_ids
    assert "2026-01-15T10:05:00Z (לא כולל)" in rec.rationale
    assert "late" not in rec.evidence_ids
