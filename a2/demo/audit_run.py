"""Offline Assignment 2 evidence audit. Never invokes a model or a data service."""

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "crew"))
from crew_cli.checks import check
from crew_cli.evidence import Snapshot, facts, utc
from crew_cli.models import AnalystReport, DecisionPlan, Evaluation
from crew_cli.policy import verify_plan
from crew_cli.quality import genuine, plan_hash
from crew_cli.sequence import ROLES, Attempt

REQUIRED = {
    "S1",
    "S2",
    "correction",
    "reviews",
    "open",
    "three_rejections",
    "malformed",
}
SIMULATIONS = {"three_rejections", "malformed"}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(path):
    return json.loads(path.read_bytes())


def inspect_answer(log, snap, case):
    d = snap.data
    sid = d["snapshot_id"]
    require(
        (log["run_id"], log["snapshot_id"], log["digest"])
        == (d["run_id"], sid, snap.digest),
        "snapshot identity",
    )
    require(
        log["limits"]
        == {"attempts": 3, "model_per_attempt": 3, "tools_per_attempt": 4},
        "budgets",
    )
    steps = log["attempts"]
    require(1 <= len(steps) <= 3, "attempt count")
    terminal = log["terminal"]
    require(terminal["snapshot_id"] == sid, "terminal snapshot")
    require(
        log["kind"] == ("correction" if case == "correction" else "standard"),
        "experiment label",
    )
    simulation = case in SIMULATIONS
    require(
        log["provider"] == ("simulation" if simulation else "ollama"),
        "provider or simulation label",
    )
    status = {"three_rejections": "rejected", "malformed": "error"}.get(
        case, "approved"
    )
    require(terminal["status"] == status, "terminal outcome")
    if simulation:
        require(terminal["plan"] is None and log["history"] == [], "failed publication")
    if case == "three_rejections":
        require(len(steps) == 3, "three rejections")
    claims = []
    previous = None
    for i, step in enumerate(steps, 1):
        require(
            (step["attempt"], step["digest"], step["snapshot_id"])
            == (i, snap.digest, sid),
            "attempt identity",
        )
        require(step["previous"] == previous, "draft or feedback not carried")
        require(
            step["model_calls"] == list(ROLES) and len(step["receipts"]) == 4,
            "missing calls or excess budget",
        )
        for receipt, (agent, tool) in zip(
            step["receipts"],
            [
                (role, name)
                for role in ("Analyst", "Critic")
                for name in ("read_evidence", "read_product_context")
            ],
            strict=True,
        ):
            require(
                receipt["agent"] == receipt["task"] == agent
                and receipt["tool"] == tool
                and receipt["snapshot_id"]
                == receipt["parameters"]["snapshot_id"]
                == sid
                and receipt["attempt"] == i
                and receipt["digest"] == snap.digest
                and receipt["run_id"] == log["run_id"],
                "receipt identity or order",
            )
            expected_ids = [
                row["evidence_id"]
                for family, row in facts(d)
                if (family == "products") == (tool == "read_product_context")
            ]
            require(receipt["returned_ids"] == expected_ids, "incomplete returned IDs")
            params = receipt["parameters"]
            if receipt["tool"] == "read_product_context":
                require(
                    params
                    == {
                        "snapshot_id": sid,
                        "product_ids": [r["product_id"] for r in d["products"]],
                    },
                    "history parameters",
                )
            else:
                require(
                    params
                    == {
                        "snapshot_id": sid,
                        "product_id": None,
                        "evidence_ids": None,
                        "result_type": None,
                    },
                    "evidence parameters",
                )
        if case == "malformed":
            require(
                len(steps) == 1
                and log["error"] == "ValidationError"
                and "evaluation" not in step,
                "malformed Evaluation",
            )
            continue
        tasks = step["tasks"]
        require([t["task"] for t in tasks] == list(ROLES), "task sequence")
        require(
            all(
                t["context"] == list(ROLES[:n]) and t["model"]
                for n, t in enumerate(tasks)
            ),
            "context",
        )
        result = Attempt(
            *(
                cls.model_validate(t["output"])
                for cls, t in zip(
                    (AnalystReport, DecisionPlan, Evaluation), tasks, strict=True
                )
            )
        )
        require(
            step["draft"] == result.plan.model_dump()
            and step["evaluation"] == result.evaluation.model_dump(),
            "saved task output",
        )
        audited = check(snap, i, step["receipts"], result)
        require(step["checked_ids"] == audited, "checked IDs")
        approved = i == len(steps) and status == "approved"
        if approved:
            require(
                result.evaluation.is_acceptable and not step.get("mismatch"),
                "approval lacks valid verdict",
            )
            verify_plan(d, [{"family": k, **r} for k, r in facts(d)], result.plan)
            require(
                terminal["plan"] == step["draft"]
                and log["history"]
                == [{"question": d["question"], "plan": terminal["plan"]}],
                "history or plan",
            )
        else:
            require(
                not result.evaluation.is_acceptable or step.get("mismatch"),
                "retry after approval",
            )
            if case == "three_rejections":
                require(not result.evaluation.is_acceptable, "simulated verdict")
        require(
            step["feedback"].startswith(result.evaluation.feedback),
            "lost Critic feedback",
        )
        previous = {"draft": step["draft"], "feedback": step["feedback"]}
        for finding in result.report.findings:
            claims.append(
                {
                    "case": case,
                    "run_id": d["run_id"],
                    "snapshot_id": sid,
                    "digest": snap.digest,
                    "attempt": i,
                    **finding.model_dump(),
                    "published": approved,
                    "cited_by": [
                        r.product_id
                        for r in result.plan.recommendations
                        if set(finding.evidence_ids).intersection(r.evidence_ids)
                    ],
                    "reads": [
                        {k: r[k] for k in ("agent", "task", "tool", "returned_ids")}
                        for r in step["receipts"]
                        if set(r["returned_ids"]).intersection(finding.evidence_ids)
                    ],
                }
            )
    if case == "correction":
        require(genuine(log), "real Critic rejection and Actor correction")
    if case == "reviews":
        require(
            any(
                r["product_id"] == 6
                and r["review_count"] == 0
                and r["avg_rating"] is None
                for r in d["rows"]
            )
            and any(
                r["product_id"] == 6 and "אין דירוג" in r["rationale"]
                for r in terminal["plan"]["recommendations"]
            ),
            "product 6 rating",
        )
    if case == "open":
        require(
            utc(d["start"]) == utc("2026-01-15T10:05:00Z")
            and utc(d["end"]) == utc("2026-01-15T10:06:00Z")
            and not d["rows"]
            and any(r["status"] == "no_final_result" for r in d["availability"])
            and "אין להסיק" in json.dumps(terminal["plan"], ensure_ascii=False),
            "open window",
        )
    return claims


def human(root, snap, plan, filename, finished_at):
    d = snap.data
    review = read(root / "reviews" / (d["snapshot_id"] + ".json"))
    require(
        review["snapshot_id"] == d["snapshot_id"]
        and review["digest"] == snap.digest
        and review["reviewer"].strip()
        and utc(review["signed_at"]) >= utc(finished_at) >= utc(d["captured_at"])
        and review["trace"] == filename
        and review["plan_sha256"] == plan_hash(plan),
        "unsigned human check",
    )
    checks = review["checks"]
    require(
        all(
            checks[k] is True
            for k in (
                "numbers",
                "sources",
                "units",
                "window",
                "recommendation",
                "limitations",
                "ids",
            )
        ),
        "manual checklist",
    )
    citations = {k for r in plan["recommendations"] for k in r["evidence_ids"]}
    require(
        citations and {c["evidence_id"] for c in review["claims"]} == citations,
        "manual coverage",
    )
    for c in review["claims"]:
        require(
            c["matches"] is True and c["expected"].strip() and c["actual"].strip(),
            "manual discrepancy",
        )


def verify_source(d, log, manifest):
    serialized = json.dumps([d, log], ensure_ascii=False).lower()
    require(
        not any(
            token in serialized
            for token in (
                "reference_checks",
                "expected.json",
                "synthetic-",
                "fixture-only",
                "mock-provider",
            )
        ),
        "non-live evidence",
    )
    require(
        not any(
            container.get(flag) is True
            for container in (d, log, manifest)
            for flag in ("simulated", "synthetic", "mock")
        ),
        "simulation marker",
    )
    require(d["history_version"] and d["products"], "missing history")
    for offset in d["offsets"]:
        require(
            offset.get("run_id", manifest["run_id"]) == manifest["run_id"]
            and offset["topic"] in manifest["topics"].values()
            and offset["partition"] == 0
            and offset["next_offset"] >= 0,
            "invalid cursor",
        )
    for row in d["rows"]:
        if "topic" in row:
            require(
                row["topic"] == manifest["topics"][row["result_type"]], "foreign sink"
            )


def cursor_map(data, manifest):
    topics = manifest["topics"]
    offsets = data["offsets"]
    cursors = {o["topic"]: o["next_offset"] for o in offsets}
    require(
        len(offsets) == len(cursors) == 4 and cursors.keys() == set(topics.values()),
        "topic cursors",
    )
    seen = set()
    counts = Counter()
    for r in data["rows"]:
        key = (
            r["result_type"],
            utc(r["window_start"]),
            utc(r["window_end"]),
            r["product_id"],
        )
        require(key not in seen, "duplicate logical key")
        seen.add(key)
        counts[topics[r["result_type"]]] += 1
    require(
        all(type(v) is int and v >= counts[k] for k, v in cursors.items()),
        "cursor precedes observed rows",
    )
    return cursors


def progression(first, second, manifest):
    earlier, later = (cursor_map(d, manifest) for d in (first, second))
    require(
        all(later[k] >= v for k, v in earlier.items()) and later != earlier,
        "snapshot cursor progression",
    )


def late_proof(s2, cited, manifest, phases, closed_ids):
    report = s2["reconciliation"]
    require(
        report
        and [report[k] for k in ("minute_cents", "five_minute_cents", "delta_cents")]
        == [42000, 43000, 1000],
        "SQL reconciliation",
    )
    require(
        utc(report["window_start"]) == utc("2026-01-15T10:00:00Z")
        and utc(report["window_end"]) == utc("2026-01-15T10:05:00Z"),
        "SQL interval",
    )
    for family, key in (
        ("metrics_1m", "minute_cents"),
        ("metrics_5m", "five_minute_cents"),
    ):
        require(
            sum(
                r["order_amount_cents"]
                for r in s2["rows"]
                if r["result_type"] == family
            )
            == report[key],
            "SQL vs observed " + family,
        )
    proof = [
        r
        for r in s2["source_evidence"]
        if r["evidence_id"] in cited and r["evidence_id"] in report["source_ids"]
    ]
    events = {r["event_id"]: r for r in proof if r.get("event_id")}
    require(
        report["evidence_id"] in cited
        and set(events) == {"s016", "s017"}
        and len(proof) == 3,
        "cited source proof",
    )
    receipts = [
        r for r in proof if not r.get("event_id") and r.get("phase", "B") == "B"
    ]
    require(
        len(receipts) == 1
        and isinstance(receipts[0].get("ids"), list)
        and bool(closed_ids)
        and len(receipts[0]["ids"]) == len(closed_ids)
        and set(receipts[0]["ids"]) == set(closed_ids)
        and utc(receipts[0]["observed_at"]) < phases["LATE"],
        "B receipt",
    )
    for key, kind, product, offset, when in (
        ("s016", "review", 5, 16, "10:00:30"),
        ("s017", "order", 7, 17, "10:00:25"),
    ):
        row = events[key]
        require(
            row["kind"] == kind
            and row["product_id"] == product
            and row["offset"] == offset
            and row["partition"] == 0
            and row.get("topic", manifest["source_topic"]) == manifest["source_topic"]
            and utc(row["event_time"]) == utc(f"2026-01-15T{when}Z"),
            "wrong late source " + key,
        )
    require(
        events["s017"]["amount_cents"] == 1000 and events["s016"]["rating"] == 1,
        "late event values",
    )


def audit(root):
    manifest = read(root / "manifest.json")
    rid = manifest["run_id"]
    require(
        root.name == rid
        and manifest["job_id"]
        and manifest["source_topic"]
        and set(manifest["topics"])
        == {"metrics_1m", "metrics_5m", "top2_1m", "alerts_1m"}
        and all(manifest["topics"].values())
        and len(set(manifest["topics"].values()) | {manifest["source_topic"]}) == 5,
        "manifest",
    )
    cases = read(root / "cases.json")
    require(
        set(cases) == REQUIRED and len(set(cases.values())) == len(REQUIRED),
        "case list",
    )
    phases = {}
    for phase, offset in zip(("A", "B", "LATE", "C"), (15, 16, 18, 25), strict=True):
        obs = read(root / "results" / (phase + ".json"))
        require(
            (obs["run_id"], obs["phase"], obs["source_next_offset"])
            == (rid, phase, offset),
            "phase " + phase,
        )
        phases[phase] = utc(obs["observed_at"])
    require(phases["A"] <= phases["B"] < phases["LATE"] <= phases["C"], "phase order")
    logs = {}
    snapshots = {}
    claims = []
    for case, filename in cases.items():
        require(re.fullmatch(r"[0-9a-f]{32}\.json", filename), "unsafe case filename")
        paths = list((root / "agents").glob("*/" + filename))
        require(len(paths) == 1, "missing trace " + case)
        log = logs[case] = read(paths[0])
        sid = paths[0].parent.name
        snap = snapshots[case] = Snapshot(
            (root / "snapshots" / (sid + ".json")).read_bytes()
        )
        d = snap.data
        require(d["run_id"] == rid and sid == d["snapshot_id"], "foreign case")
        if case not in SIMULATIONS:
            verify_source(d, log, manifest)
            require(
                utc(d["captured_at"])
                <= utc(log["bound_at"])
                <= utc(log["finished_at"]),
                "request timestamps",
            )
        claims.extend(inspect_answer(log, snap, case))
        if case in ("S1", "S2"):
            human(root, snap, log["terminal"]["plan"], filename, log["finished_at"])
    s1, s2 = snapshots["S1"].data, snapshots["S2"].data
    first = logs["S1"]
    require(
        snapshots["correction"].digest == snapshots["S1"].digest,
        "correction must use S1",
    )
    require(
        len({snapshots[k].data["snapshot_id"] for k in ("S1", "S2", "open", "reviews")})
        == 4,
        "fresh question snapshots",
    )
    progression(s1, s2, manifest)
    require(
        s1["snapshot_id"] != s2["snapshot_id"]
        and s1["history_version"] == s2["history_version"]
        and phases["B"]
        <= utc(s1["captured_at"])
        <= utc(first["bound_at"])
        < phases["LATE"]
        <= phases["C"]
        <= utc(first["released_at"])
        <= utc(first["finished_at"])
        <= utc(s2["captured_at"]),
        "S1 barrier or S2 timing",
    )
    require(
        s1["reconciliation"] is None
        and not any(r["result_type"] == "metrics_5m" for r in s1["rows"]),
        "snapshot progression",
    )
    for data, counts in ((s1, (4, 0, 2, 1)), (s2, (9, 4, 5, 1))):
        actual = Counter(r["result_type"] for r in data["rows"])
        require(
            actual
            == Counter(
                dict(
                    zip(
                        ("metrics_1m", "metrics_5m", "top2_1m", "alerts_1m"),
                        counts,
                        strict=True,
                    )
                )
            ),
            "observed family counts",
        )
        require(
            data["products"]
            and set(manifest["topics"].values())
            == {o["topic"] for o in data["offsets"]},
            "topic cursors",
        )
    first_rows = {r["evidence_id"]: r for r in s1["rows"]}
    final_rows = {r["evidence_id"]: r for r in s2["rows"]}
    require(len(first_rows) == 7 and len(final_rows) == 19, "logical row IDs")
    for key, row in first_rows.items():
        require(
            key in final_rows
            and all(
                row.get(k) == final_rows[key].get(k)
                for k in (
                    "result_type",
                    "product_id",
                    "window_start",
                    "window_end",
                    "order_count",
                    "order_amount_cents",
                    "review_count",
                    "negative_review_count",
                    "avg_rating",
                    "negative_review_pct",
                    "rank",
                    "alert_type",
                )
            ),
            "B row changed after LATE",
        )
    for case in ("S1", "S2"):
        require(
            any(
                r["product_id"] == 5 and r["priority"] == "high"
                for r in logs[case]["terminal"]["plan"]["recommendations"]
            ),
            "missing alert decision",
        )
    cited = {
        k
        for r in logs["S2"]["terminal"]["plan"]["recommendations"]
        for k in r["evidence_ids"]
    }
    late_proof(s2, cited, manifest, phases, first_rows)
    return claims


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run", type=Path)
    root = parser.parse_args().run.resolve()
    output = root / "claims.json"
    rows = audit(root)
    output.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"{len(rows)} claims checked. Verify semantic accuracy and provenance manually."
    )
