from types import SimpleNamespace

import pytest

from shopil_crew.checks import check, findings, read_sources
from shopil_crew.evidence import bind
from shopil_crew.models import AnalystReport, DecisionPlan, Evaluation
from shopil_crew.sequence import Attempt


@pytest.mark.parametrize(
    "fault",
    ["missing", "borrowed", "old", "foreign", "unit", "window", "amount", "good"],
)
def test_gate(snap, fault):
    d = snap.data
    log = []
    for role in ("Analyst", "Critic"):
        task = SimpleNamespace(agent=SimpleNamespace(tools=bind(snap, role, 1, log)))
        rows = read_sources(task, d)
    if fault == "missing":
        log.pop()
    elif fault == "borrowed":
        log[2] = log[0]
    elif fault == "old":
        log[-1]["attempt"] = 0
    claim = next(findings(rows[0]))
    changes = {
        "unit": {"unit": "ILS"},
        "window": {"window": "past"},
        "amount": {"value": 44},
    }
    report = AnalystReport(
        snapshot_id=d["snapshot_id"],
        findings=[claim.model_copy(update=changes.get(fault, {}))],
        limitations=["חסר"],
    )
    plan = DecisionPlan(
        snapshot_id=d["snapshot_id"],
        summary="בדיקה",
        recommendations=[
            {
                "product_id": 5,
                "priority": "high",
                "action": "בדקו",
                "rationale": "התראה",
                "missing_information": "גורם",
                "evidence_ids": [
                    "unknown" if fault == "foreign" else "metrics_1m-5",
                    "h5",
                ],
            }
        ],
    )
    result = Attempt(report, plan, Evaluation(feedback="yes", is_acceptable=True))
    if fault == "good":
        assert "h5" in check(snap, 1, log, result)
    else:
        with pytest.raises(ValueError):
            check(snap, 1, log, result)


@pytest.mark.parametrize(
    "instant,valid", [("09:59:59", False), ("10:00:00", True), ("10:05:00", False)]
)
def test_point_claim_and_corroboration(data, instant, valid):
    import json

    from shopil_crew.evidence import Snapshot

    event = {
        "source": "broker",
        "event_time": f"2026-01-15T{instant}Z",
        "amount_cents": 125,
        "units": "agorot",
        "product_id": 6,
    }
    data["source_evidence"] = [{**event, "evidence_id": k} for k in ("one", "two")]
    snap = Snapshot(json.dumps(data).encode())
    receipts = []
    for role in ("Analyst", "Critic"):
        read_sources(
            SimpleNamespace(agent=SimpleNamespace(tools=bind(snap, role, 1, receipts))),
            data,
        )
    claim = next(findings(data["source_evidence"][0])).model_copy(
        update={"evidence_ids": ["one", "two"]}
    )
    result = Attempt(
        AnalystReport(
            snapshot_id=data["snapshot_id"], findings=[claim], limitations=["scope"]
        ),
        DecisionPlan(
            snapshot_id=data["snapshot_id"], summary="בדיקה", recommendations=[]
        ),
        Evaluation(feedback="ok", is_acceptable=True),
    )
    if valid:
        assert "two" in check(snap, 1, receipts, result)
    else:
        with pytest.raises(ValueError, match="verify"):
            check(snap, 1, receipts, result)


def test_other_product_needs_explicit_store_reconciliation():
    from pathlib import Path

    from shopil_crew.evidence import Snapshot

    snap = Snapshot(
        (Path(__file__).parent / "fixtures" / "synthetic-2.json").read_bytes()
    )
    receipts = []
    for role in ("Analyst", "Critic"):
        read_sources(
            SimpleNamespace(agent=SimpleNamespace(tools=bind(snap, role, 1, receipts))),
            snap.data,
        )
    sid = snap.data["snapshot_id"]
    report = AnalystReport(
        snapshot_id=sid,
        findings=[next(findings(snap.data["rows"][0]))],
        limitations=["scope"],
    )
    rec = {
        "product_id": 5,
        "priority": "high",
        "action": "בדקו",
        "rationale": "התראה",
        "missing_information": "גורם",
        "evidence_ids": ["metrics_1m-5", "late"],
    }

    def validate():
        plan = DecisionPlan(snapshot_id=sid, summary="בדיקה", recommendations=[rec])
        return check(
            snap,
            1,
            receipts,
            Attempt(report, plan, Evaluation(is_acceptable=True, feedback="check")),
        )

    with pytest.raises(ValueError, match="source product"):
        validate()
    rec["evidence_ids"].append("gap")
    assert "late" in validate()
