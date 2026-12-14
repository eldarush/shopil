"""Fail closed, persist each attempt, and never recapture on a retry."""

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import httpx

from .checks import check
from .evidence import facts
from .policy import verify_plan
from .runtime import run_attempt


def now():
    return datetime.now(UTC).isoformat()


def safe_id(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value):
        raise ValueError("unsafe identifier")
    return value


def wait_for_release(barrier, seconds):
    barrier = Path(barrier)
    barrier.mkdir(exist_ok=True, parents=True)
    if (barrier / "release").exists():
        raise ValueError("stale release")
    (barrier / "ready").touch(exist_ok=False)
    until = monotonic() + seconds
    while not (barrier / "release").is_file():
        if monotonic() >= until:
            raise TimeoutError("barrier timeout")
        sleep(0.05)


def answer(
    snapshot,
    root,
    barrier=None,
    *,
    timeout=180,
    runner=run_attempt,
    kind="standard",
    inject=None,
):
    d = snapshot.data
    sid = safe_id(d["snapshot_id"])
    folder = Path(root) / "agents" / sid
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / (uuid4().hex + ".json")
    log = {
        "snapshot_id": sid,
        "run_id": d["run_id"],
        "digest": snapshot.digest,
        "kind": kind,
        "provider": "ollama" if runner is run_attempt else "simulation",
        "bound_at": now(),
        "attempts": [],
        "history": [],
        "limits": {"attempts": 3, "model_per_attempt": 3, "tools_per_attempt": 4},
    }

    def save():
        tmp = path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(log, ensure_ascii=False, allow_nan=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(path)

    def finish(status, feedback, plan=None):
        result = {
            "status": status,
            "snapshot_id": sid,
            "plan": plan,
            "feedback": feedback,
        }
        log.update(terminal=result, finished_at=now())
        if plan is not None:
            log["history"].append({"question": d["question"], "plan": plan})
        save()
        return result

    previous = None
    try:
        save()
        if barrier:
            wait_for_release(barrier, timeout)
            log["released_at"] = now()
        for attempt in range(1, 4):
            entry = {
                "attempt": attempt,
                "digest": snapshot.digest,
                "snapshot_id": sid,
                "tasks": [],
                "model_calls": [],
                "receipts": [],
                "previous": previous,
            }
            log["attempts"].append(entry)
            save()
            if inject is not None and attempt == 1:
                entry["injected"] = True
                result = runner(snapshot, entry, previous, transform=inject)
            else:
                result = runner(snapshot, entry, previous)
            entry["draft"] = result.plan.model_dump()
            entry["evaluation"] = result.evaluation.model_dump()
            entry["checked_ids"] = sorted(
                {
                    i
                    for r in entry["receipts"]
                    if r["agent"] == "Critic"
                    for i in r["returned_ids"]
                }
            )
            if len(entry["model_calls"]) > 3 or len(entry["receipts"]) > 4:
                raise RuntimeError("attempt budget exceeded")
            feedback = result.evaluation.feedback
            try:
                check(snapshot, attempt, entry["receipts"], result)
                verify_plan(d, [{"family": f, **r} for f, r in facts(d)], result.plan)
            except ValueError as mismatch:
                entry["mismatch"] = str(mismatch)
                feedback += " " + str(mismatch)
            entry["feedback"] = feedback
            if result.evaluation.is_acceptable and "mismatch" not in entry:
                return finish("approved", feedback, entry["draft"])
            previous = {"draft": entry["draft"], "feedback": feedback}
            save()
        return finish("rejected", "לא התקבלה המלצה מאושרת לאחר שלושה ניסיונות.")
    except (
        ValueError,
        TypeError,
        LookupError,
        RuntimeError,
        OSError,
        httpx.HTTPError,
    ) as exc:
        # Never echo provider payloads, credentials or rejected drafts to the manager.
        log["error"] = type(exc).__name__
        return finish("error", "אירעה שגיאה. אין המלצה מאושרת.")
