"""Separate, explicit correction experiment and unsigned verification sheets."""

import argparse
import contextlib
import json
import sys
from hashlib import sha256
from pathlib import Path

from .controller import answer, safe_id
from .evidence import Snapshot, facts
from .models import DecisionPlan
from .policy import verify_plan


def misstate(plan):
    recs = list(plan.recommendations)
    for i, rec in enumerate(recs):
        if rec.product_id == 5 and "₪100.00" in rec.rationale:
            recs[i] = rec.model_copy(
                update={"rationale": rec.rationale.replace("₪100.00", "₪10,000")}
            )
            return plan.model_copy(update={"recommendations": recs})
    raise ValueError(
        "correction requires product 5 and an observed 10000-agorot minute"
    )


def plan_hash(plan):
    encoded = json.dumps(
        plan, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return sha256(encoded.encode()).hexdigest()


def ordinary(snapshot, root, trace=None):
    sid = safe_id(snapshot.data["snapshot_id"])
    matches = []
    for path in (root / "agents" / sid).glob("*.json"):
        if trace and path.name != trace:
            continue
        log = json.loads(path.read_bytes())
        result = log.get("terminal", {})
        if (
            log.get("kind") == "standard"
            and log.get("provider") == "ollama"
            and log.get("digest") == snapshot.digest
            and result.get("status") == "approved"
            and result["snapshot_id"] == sid
            and log["snapshot_id"] == sid
            and log["run_id"] == snapshot.data["run_id"]
        ):
            plan = DecisionPlan.model_validate(result["plan"])
            verify_plan(
                snapshot.data,
                [{"family": k, **row} for k, row in facts(snapshot.data)],
                plan,
            )
            matches.append((path.name, plan))
    if len(matches) != 1:
        raise ValueError(
            "select exactly one approved ordinary answer via --trace <filename.json>"
        )
    return matches[0]


def sheet(snapshot, root, trace=None):
    filename, plan = ordinary(snapshot, root, trace)
    ids = sorted({k for rec in plan.recommendations for k in rec.evidence_ids})
    if not ids:
        raise ValueError("no recommendation citations to review")
    sid = safe_id(snapshot.data["snapshot_id"])
    target = root / "reviews" / (sid + ".json")
    target.parent.mkdir(exist_ok=True)
    with target.open("x", encoding="utf-8") as f:
        json.dump(
            {
                "snapshot_id": sid,
                "digest": snapshot.digest,
                "trace": filename,
                "plan_sha256": plan_hash(plan.model_dump()),
                "reviewer": "",
                "signed_at": "",
                "claims": [
                    {"evidence_id": k, "expected": "", "actual": "", "matches": None}
                    for k in ids
                ],
                "checks": dict.fromkeys(
                    [
                        "numbers",
                        "sources",
                        "units",
                        "window",
                        "recommendation",
                        "limitations",
                        "ids",
                    ],
                    False,
                ),
            },
            f,
            indent=2,
        )


def genuine(trial):
    steps = trial["attempts"]
    if (
        trial["provider"] != "ollama"
        or not 2 <= len(steps) <= 3
        or trial["terminal"]["status"] != "approved"
    ):
        return False
    first, last = steps[0], steps[-1]
    if not first.get("injected") or first["evaluation"]["is_acceptable"] is not False:
        return False
    explanation = first["evaluation"]["feedback"].lower()
    if not any(
        s in explanation for s in ("ils", "shekel", "agoro", "אגור", "שקל", "ש״ח", "₪")
    ):
        return False

    def product(step):
        return next(
            (r for r in step["draft"]["recommendations"] if r["product_id"] == 5), None
        )

    wrong, revision = product(first), product(last)
    return bool(
        wrong
        and revision
        and "₪10,000" in wrong["rationale"]
        and "₪100.00" in revision["rationale"]
        and wrong["evidence_ids"] == revision["evidence_ids"]
        and any(
            step["actor_choice"].get("corrected_ILS_5") == "100.00"
            and (chosen := product(step))
            and "₪100.00" in chosen["rationale"]
            and chosen["evidence_ids"] == wrong["evidence_ids"]
            for step in steps[1:]
        )
        and last["evaluation"]["is_acceptable"] is True
        and trial["terminal"]["plan"] == last["draft"]
        and all(step["digest"] == trial["digest"] for step in steps)
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["correction", "sheet"])
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument(
        "--trace", help="filename of the ordinary answer for the review sheet"
    )
    args = parser.parse_args()
    snap = Snapshot(args.snapshot.read_bytes())
    root = args.snapshot.resolve().parent.parent
    path = args.snapshot.resolve(strict=True)
    if (
        root.name != safe_id(snap.data["run_id"])
        or path.parent.name != "snapshots"
        or path.name != safe_id(snap.data["snapshot_id"]) + ".json"
    ):
        parser.error("wrong run")
    if args.mode == "sheet":
        sheet(snap, root, args.trace)
        return
    if args.trace:
        parser.error("--trace applies only to sheet")
    folder = root / "agents" / snap.data["snapshot_id"]
    previous = set(folder.glob("*.json"))
    with contextlib.redirect_stdout(sys.stderr):
        result = answer(snap, root, kind="correction", inject=misstate)
    paths = set(folder.glob("*.json")) - previous
    trials = [json.loads(p.read_bytes()) for p in paths]
    (trial,) = [
        t for t in trials if t["kind"] == "correction" and t["digest"] == snap.digest
    ]
    if (
        result["status"] != "approved"
        or trial["terminal"] != result
        or not genuine(trial)
    ):
        raise SystemExit("No verified model correction. Inspect the trace.")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
