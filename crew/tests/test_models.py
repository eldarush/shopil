import pytest
from pydantic import ValidationError

from shopil_crew.models import (
    AnalystReport,
    DecisionPlan,
    Evaluation,
    Finding,
    Recommendation,
)


def test_required_fields_and_null():
    finding = {
        "product_id": 6,
        "source": "test",
        "window": "[a,b)",
        "metric": "rating",
        "value": None,
        "unit": "stars",
        "evidence_ids": ["r"],
    }
    report = AnalystReport(
        snapshot_id="s", findings=[finding], limitations=["no reviews"]
    )
    assert report.findings[0].value is None
    rec = {
        "product_id": 6,
        "priority": "monitor",
        "action": "עקבו",
        "rationale": "חסר מידע",
        "evidence_ids": ["r"],
        "missing_information": "ביקורות",
    }
    plan = {"snapshot_id": "s", "summary": "מעקב", "recommendations": [rec] * 3}
    for cls, data in [
        (Finding, finding),
        (AnalystReport, report.model_dump()),
        (DecisionPlan, plan),
        (Recommendation, rec),
        (Evaluation, {"feedback": "ok", "is_acceptable": True}),
    ]:
        assert cls.model_validate(data)
        for key in data:
            with pytest.raises(ValidationError):
                cls.model_validate({k: v for k, v in data.items() if k != key})
    with pytest.raises(ValidationError):
        DecisionPlan(**{**plan, "recommendations": [rec] * 4})
    with pytest.raises(ValidationError):
        DecisionPlan(**{**plan, "summary": "English only"})


@pytest.mark.parametrize("bad", ["false", 1, None, {}])
def test_strict_verdict(bad):
    with pytest.raises(ValidationError):
        Evaluation(feedback="ok", is_acceptable=bad)
