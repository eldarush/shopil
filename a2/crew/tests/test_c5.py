import pytest

from crew_cli.evidence import facts
from crew_cli.policy import choices, plan_for, verify_plan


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
