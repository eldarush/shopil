import json
from pathlib import Path

import pytest

from shopil_crew.evidence import Snapshot, facts
from shopil_crew.policy import plan_for
from shopil_crew.quality import misstate, sheet
from shopil_crew.runtime import review_proposal


def cases():
    data = json.loads(
        (Path(__file__).parent / "fixtures" / "synthetic-1.json").read_bytes()
    )
    data.update(
        snapshot_id="dev-correction",
        run_id="synthetic-quality",
        question="מה נדרש למוצר 5 בדקה הראשונה?",
        end="2026-01-15T10:01:00Z",
    )
    for row in data["rows"]:
        if row["product_id"] == 5:
            row["order_amount_cents"] = 10000
    yield Snapshot(json.dumps(data).encode())
    data.update(snapshot_id="dev-reviews", question="מה דירוג ביקורות מוצר 6 בזרם?")
    yield Snapshot(json.dumps(data).encode())
    data.update(
        snapshot_id="dev-open",
        question="מה סכום ההזמנות בחלון 10:05 עד 10:06?",
        start="2026-01-15T10:05:00Z",
        end="2026-01-15T10:06:00Z",
        rows=[],
        source_evidence=[],
    )
    data["availability"] = [
        {
            "source": "sqlite",
            "product_id": 6,
            "status": "no_final_result",
            "evidence_id": "pending",
            "window_start": data["start"],
            "window_end": data["end"],
            "units": "availability",
            "result_type": "metrics_1m",
        }
    ]
    yield Snapshot(json.dumps(data).encode())


def test_critic_sees_actual_currency_claim_and_independent_value():
    data = next(cases()).data
    rows = [{"family": f, **r} for f, r in facts(data)]
    plan = plan_for(data, rows, [(5, "high", "review")])
    wrong = review_proposal(misstate(plan), rows)
    assert "Proposal ILS: 10000.00\nTool ILS: 100.00" in wrong
    assert "Proposal ILS: 100.00\nTool ILS: 100.00" in review_proposal(plan, rows)
    minute = next(
        r for r in rows if r["family"] == "metrics_1m" and r["product_id"] == 5
    )
    minute["order_amount_cents"] = 127
    assert "Proposal ILS: 100.00\nTool ILS: 1.27" in review_proposal(plan, rows)


def test_critic_separates_store_reconciliation_from_product_minute():
    data = json.loads(
        (Path(__file__).parent / "fixtures" / "synthetic-2.json").read_bytes()
    )
    rows = [{"family": f, **r} for f, r in facts(data)]
    plan = plan_for(data, rows, [(5, "high", "review")])
    prompt = review_proposal(plan, rows)
    rec = plan.recommendations[0]
    assert "STORE totals" in prompt
    assert "closed minute alert" in prompt
    for family in (
        "metrics_1m",
        "metrics_5m",
        "alerts_1m",
        "reconciliation",
        "source_evidence",
    ):
        assert f'"family":"{family}"' in prompt
    minute = next(
        r for r in rows if r["family"] == "metrics_1m" and r["product_id"] == 5
    )
    assert f"Tool ILS: {minute['order_amount_cents'] / 100:.2f}" in prompt
    assert data["reconciliation"]["evidence_id"] in rec.evidence_ids
    assert f'"delta_cents":{data["reconciliation"]["delta_cents"]}' in prompt


def test_quality(tmp_path):
    for snap, decision, fragment in zip(
        cases(),
        [(5, "high", "review"), (6, "monitor", "watch"), (6, "monitor", "wait")],
        ["₪100.00", "אין דירוג", "אין תוצאה סופית"],
        strict=True,
    ):
        data = snap.data
        plan = plan_for(data, [{"family": f, **r} for f, r in facts(data)], [decision])
        assert fragment in plan.recommendations[0].rationale
        if decision[0] == 5:
            wrong = misstate(plan)
            assert "₪10,000" in wrong.recommendations[0].rationale
            assert (
                wrong.recommendations[0].evidence_ids
                == plan.recommendations[0].evidence_ids
            )
            assert "₪100.00" in plan.recommendations[0].rationale
        with pytest.raises(ValueError, match="ordinary"):
            sheet(snap, tmp_path)
        folder = tmp_path / "agents" / data["snapshot_id"]
        folder.mkdir(parents=True)
        log = {
            "kind": "standard",
            "provider": "ollama",
            "digest": snap.digest,
            "run_id": data["run_id"],
            "snapshot_id": data["snapshot_id"],
            "terminal": {
                "snapshot_id": data["snapshot_id"],
                "status": "approved",
                "plan": plan.model_dump(),
            },
        }
        (folder / "test.json").write_text(json.dumps(log))
        sheet(snap, tmp_path)
        review = json.loads(
            (tmp_path / "reviews" / (data["snapshot_id"] + ".json")).read_bytes()
        )
        assert (
            not review["reviewer"]
            and not review["signed_at"]
            and not any(review["checks"].values())
        )
        assert {r["evidence_id"] for r in review["claims"]} == set(
            plan.recommendations[0].evidence_ids
        )
        with pytest.raises(FileExistsError):
            sheet(snap, tmp_path)


if __name__ == "__main__":
    from shopil_crew.controller import answer

    root = Path(__file__).resolve().parents[2] / "Output" / "synthetic-quality"
    (root / "snapshots").mkdir(parents=True, exist_ok=True)
    for snap in cases():
        sid = snap.data["snapshot_id"]
        (root / "snapshots" / (sid + ".json")).write_bytes(snap.raw)
        correction = sid == "dev-correction"
        result = answer(
            snap,
            root,
            kind="correction" if correction else "standard",
            inject=misstate if correction else None,
        )
        print(sid, result["status"], flush=True)


def test_only_a_model_rejection_and_matching_revision_qualify():
    from shopil_crew.quality import genuine

    snap = next(cases())
    data = snap.data
    proposal = plan_for(
        data, [{"family": f, **r} for f, r in facts(data)], [(5, "high", "review")]
    )
    first = {
        "digest": snap.digest,
        "injected": True,
        "draft": misstate(proposal).model_dump(),
        "evaluation": {"is_acceptable": False, "feedback": "10,000 agorot is 100 ILS"},
    }
    last = {
        "digest": snap.digest,
        "draft": proposal.model_dump(),
        "actor_choice": {"corrected_ILS_5": "100.00"},
        "evaluation": {"is_acceptable": True},
    }
    trial = {
        "attempts": [first, last],
        "provider": "ollama",
        "digest": snap.digest,
        "terminal": {"status": "approved", "plan": proposal.model_dump()},
    }
    assert genuine(trial)
    retained = {**last, "actor_choice": {}}
    second = {
        **last,
        "evaluation": {"is_acceptable": False, "feedback": "revise action"},
    }
    assert genuine({**trial, "attempts": [first, second, retained]})
    assert not genuine({**trial, "attempts": [first, retained]})
    assert not genuine({**trial, "provider": "simulation"})
    first["evaluation"]["is_acceptable"] = True
    assert not genuine(trial)
    first["evaluation"]["is_acceptable"] = False
    last["digest"] = "unrelated"
    assert not genuine(trial)
