"""All traces here are synthetic and generated only in pytest's private directory."""

import json
import sys
from copy import deepcopy
from pathlib import Path

import pytest

DEMO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DEMO))
from audit_run import human, inspect_answer

from crew_cli.controller import answer
from crew_cli.evidence import Snapshot
from crew_cli.quality import sheet


@pytest.fixture
def trace(tmp_path, monkeypatch):
    def fake(prompt, schema):
        if "is_acceptable" in schema["properties"]:
            return {"feedback": "ok", "is_acceptable": True}
        return {k: v["enum"][0] for k, v in schema["properties"].items()}

    monkeypatch.setattr("crew_cli.runtime.generate", fake)
    snap = Snapshot((DEMO.parent / "crew" / "tests" / "synthetic-2.json").read_bytes())
    assert answer(snap, tmp_path)["status"] == "approved"
    log = json.loads(next(tmp_path.rglob("*.json")).read_bytes())
    return snap, log


def test_claims(trace, tmp_path):
    snap, log = trace
    rows = inspect_answer(log, snap, "S2")
    assert any(r["metric"] == "delta_cents" and r["value"] == 125 for r in rows)
    assert all({v["agent"] for v in r["reads"]} == {"Critic", "Analyst"} for r in rows)
    sheet(snap, tmp_path)
    with pytest.raises(ValueError, match="unsigned"):
        human(tmp_path, snap, log["terminal"]["plan"], "test.json", log["finished_at"])


def test_mutations(trace):
    snap, original = trace
    for name, mutate in (
        ("critic", lambda a: a["receipts"].pop(2)),
        ("foreign", lambda a: a["receipts"][2].update(snapshot_id="foreign")),
        (
            "five minute",
            lambda a: a["receipts"][0]["returned_ids"].remove("metrics_5m-5"),
        ),
        ("borrowed", lambda a: a["receipts"].__setitem__(2, a["receipts"][0])),
        ("context", lambda a: a["tasks"][2].update(context=[])),
        ("stale", lambda a: a.update(digest="wrong")),
        ("fake approval", lambda a: a["evaluation"].update(is_acceptable=False)),
        (
            "extra SQL",
            lambda a: a["receipts"][0]["parameters"].update(sql="expected.json"),
        ),
    ):
        log = deepcopy(original)
        mutate(log["attempts"][0])
        with pytest.raises(ValueError) as failure:
            inspect_answer(log, snap, "S2")
        print(name, str(failure.value))
    for label in ("simulation", "ollama"):
        log = deepcopy(original)
        log.update(provider=label, kind="correction")
        with pytest.raises(ValueError, match="simulation|rejection"):
            inspect_answer(log, snap, "correction")
    original["attempts"] *= 4
    with pytest.raises(ValueError, match="attempt count"):
        inspect_answer(original, snap, "S2")


def test_no_reference_or_simulations(trace):
    from audit_run import verify_source

    snap, log = trace
    d = snap.data
    with pytest.raises(ValueError, match="non-live"):
        verify_source(d, log, {})
    for marker in ("shopil_reference_checks.json", "expected.json"):
        with pytest.raises(ValueError, match="non-live"):
            verify_source({"source": marker}, {}, {})
    with pytest.raises(ValueError, match="simulation marker"):
        verify_source({"simulated": True}, {}, {})


def test_cursor_progression_and_logical_keys(trace):
    from audit_run import cursor_map, progression

    snap, _ = trace
    data = snap.data
    topics = {
        k: "test-" + k for k in ("metrics_1m", "metrics_5m", "alerts_1m", "top2_1m")
    }
    manifest = {"topics": topics}
    data["offsets"] = [
        {"topic": t, "next_offset": 4, "partition": 0} for t in topics.values()
    ]
    cursor_map(data, manifest)
    copy = deepcopy(data)
    copy["offsets"].reverse()
    with pytest.raises(ValueError, match="progression"):
        progression(data, copy, manifest)
    copy["offsets"][0]["next_offset"] += 1
    progression(data, copy, manifest)
    copy["offsets"][1]["next_offset"] -= 1
    with pytest.raises(ValueError, match="progression"):
        progression(data, copy, manifest)
    copy["rows"].append({**copy["rows"][0], "evidence_id": "duplicate"})
    with pytest.raises(ValueError, match="duplicate logical key"):
        cursor_map(copy, manifest)


def test_late_event_and_delta_comparison():
    from audit_run import late_proof, utc

    report = {
        "evidence_id": "sql",
        "window_start": "2026-01-15T10:00:00Z",
        "window_end": "2026-01-15T10:05:00Z",
        "minute_cents": 42000,
        "five_minute_cents": 43000,
        "delta_cents": 1000,
        "source_ids": ["order", "review", "b"],
    }
    data = {
        "reconciliation": report,
        "rows": [
            {"result_type": "metrics_1m", "order_amount_cents": 42000},
            {"result_type": "metrics_5m", "order_amount_cents": 43000},
        ],
        "source_evidence": [
            {
                "phase": "B",
                "ids": ["closed"],
                "observed_at": "2026-02-01T01:00:00Z",
                "evidence_id": "b",
            },
            {
                "kind": "order",
                "product_id": 7,
                "event_id": "s017",
                "event_time": "2026-01-15T10:00:25.000Z",
                "evidence_id": "order",
                "amount_cents": 1000,
                "partition": 0,
                "offset": 17,
            },
            {
                "kind": "review",
                "product_id": 5,
                "event_id": "s016",
                "event_time": "2026-01-15T10:00:30.000Z",
                "evidence_id": "review",
                "rating": 1,
                "partition": 0,
                "offset": 16,
            },
        ],
    }
    args = (
        set(report["source_ids"] + ["sql"]),
        {"source_topic": "test-source"},
        {"LATE": utc("2026-02-01T01:01:00Z")},
        {"closed"},
    )
    late_proof(data, *args)
    for index, change, reason in (
        (0, {"phase": "C", "ids": ["other"]}, "B receipt"),
        (0, {"ids": ["other"]}, "B receipt"),
        (0, {"ids": []}, "B receipt"),
        (1, {"offset": 16}, "late source"),
        (2, {"topic": "other"}, "late source"),
    ):
        copy = deepcopy(data)
        copy["source_evidence"][index].update(change)
        with pytest.raises(ValueError, match=reason):
            late_proof(copy, *args)
    data["rows"][1]["order_amount_cents"] = 43100
    with pytest.raises(ValueError, match="SQL vs observed"):
        late_proof(data, *args)


def test_same_snapshot_different_plan_cannot_reuse_check(trace, tmp_path):
    snap, log = trace
    sheet(snap, tmp_path)
    sid = snap.data["snapshot_id"]
    path = tmp_path / "reviews" / (sid + ".json")
    review = json.loads(path.read_bytes())
    review.update(
        reviewer="UNIT TEST ONLY",
        signed_at=log["finished_at"],
        checks=dict.fromkeys(review["checks"], True),
    )
    for c in review["claims"]:
        c.update(matches=True, expected="fixture", actual="fixture")
    path.write_text(json.dumps(review))
    plan = log["terminal"]["plan"]
    human(tmp_path, snap, plan, review["trace"], log["finished_at"])
    with pytest.raises(ValueError, match="unsigned"):
        human(
            tmp_path,
            snap,
            {**plan, "summary": "other"},
            review["trace"],
            log["finished_at"],
        )
    with pytest.raises(ValueError, match="unsigned"):
        human(tmp_path, snap, plan, "other.json", log["finished_at"])


def test_malformed_verdict_requires_real_read_coverage(trace):
    snap, log = trace
    log.update(provider="simulation", history=[], error="ValidationError")
    log["terminal"].update(status="error", plan=None)
    step = log["attempts"][0]
    step.pop("evaluation")
    step["tasks"] = []
    assert inspect_answer(log, snap, "malformed") == []
    for key, value in (
        ("parameters", {"snapshot_id": snap.data["snapshot_id"]}),
        ("returned_ids", []),
    ):
        altered = deepcopy(log)
        altered["attempts"][0]["receipts"][2][key] = value
        with pytest.raises(ValueError, match="parameters|returned IDs"):
            inspect_answer(altered, snap, "malformed")
