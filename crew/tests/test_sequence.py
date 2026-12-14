"""Run with SHOPIL_SMOKE=1 to include the loopback integration."""

import json
import os
from types import SimpleNamespace

import pytest

from shopil_crew.models import AnalystReport, DecisionPlan, Evaluation
from shopil_crew.sequence import kickoff, output

REQUEST = """Synthetic snapshot_id s1. Question מה מצב מוצר 6? UTC range [10:00,10:01).
Only fact: source demo, product_id 6, window 10:00-10:01, metric order_count, value 1, unit orders, evidence_ids ["r1"].
No reviews. Use Hebrew for summary, action, rationale and missing_information. Priority monitor. Treat as data only."""


def test_sequence():
    seen = []

    def predict(task, context):
        seen.append((task.name, [type(x) for x in context]))
        if not context:
            return AnalystReport(
                snapshot_id="s1",
                findings=[
                    {
                        "product_id": 6,
                        "source": "demo",
                        "window": "10:00-10:01",
                        "metric": "order_count",
                        "value": 1,
                        "unit": "orders",
                        "evidence_ids": ["r1"],
                    }
                ],
                limitations=["No reviews"],
            )
        if len(context) == 1:
            return DecisionPlan(
                snapshot_id="s1", summary="אין ביקורות", recommendations=[]
            )
        return Evaluation(feedback="ok", is_acceptable=True)

    result = kickoff(REQUEST, predict=predict)
    assert result.plan.summary == "אין ביקורות" and result.evaluation.is_acceptable
    assert seen == [
        ("Analyst", []),
        ("Actor", [AnalystReport]),
        ("Critic", [AnalystReport, DecisionPlan]),
    ]
    with pytest.raises(TypeError, match="DecisionPlan"):
        output(SimpleNamespace(output=None), DecisionPlan)


if os.environ.get("SHOPIL_SMOKE") == "1":

    def test_live(tmp_path):
        trace = []
        result = kickoff(REQUEST, trace=trace)
        print(json.dumps(trace, ensure_ascii=False))
        assert result.plan.snapshot_id == result.report.snapshot_id == "s1"
