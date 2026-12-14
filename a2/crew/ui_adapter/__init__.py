"""Process boundary. Every request captures once, including retries."""

import hashlib
import json
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

from crew_cli.evidence import Snapshot, facts, utc
from crew_cli.models import DecisionPlan
from crew_cli.policy import verify_plan

A2 = Path(__file__).resolve().parents[2]


@dataclass
class Session:
    active: str = ""
    seen: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class View:
    status: str
    snapshot: Snapshot | None = None
    plan: DecisionPlan | None = None
    diagnostics: str = ""


def command(args, timeout):
    return subprocess.run(
        args, check=True, timeout=timeout, capture_output=True, encoding="utf-8"
    ).stdout.strip()


def decode(snap, response):
    if (
        set(response) != {"status", "snapshot_id", "plan", "feedback"}
        or response["snapshot_id"] != snap.data["snapshot_id"]
        or not isinstance(response["feedback"], str)
    ):
        raise ValueError("wrong response")
    status = response["status"]
    if status == "approved":
        plan = DecisionPlan.model_validate(response["plan"])
        verify_plan(snap.data, [{"family": k, **r} for k, r in facts(snap.data)], plan)
    elif status in ("rejected", "error") and response["plan"] is None:
        plan = None
    else:
        raise ValueError("invalid publication")
    return View(status, snap, plan, response["feedback"])


def ask(session, manifest, warehouse, question, start, end):
    token = uuid4().hex
    session.active = token
    snap = None
    try:
        if not question.strip() or utc(start) >= utc(end):
            raise ValueError("invalid question or range")
        root = manifest.resolve().parent
        run_id = json.loads(manifest.read_bytes())["run_id"]
        request = {
            "request_id": token,
            "question": question,
            "start": start,
            "end": end,
        }
        directory = root / "requests"
        directory.mkdir(exist_ok=True)
        path = directory / (token + ".json")
        with path.open("x", encoding="utf-8") as f:
            json.dump(request, f, ensure_ascii=False)
        existing = {p.stem for p in (root / "snapshots").glob("*.json")}
        result = command(
            [
                "uv",
                "run",
                "--directory",
                str(A2 / "evidence"),
                "--locked",
                "python",
                "-m",
                "evidence_cli",
                "capture",
                "--manifest",
                str(manifest.resolve()),
                "--warehouse",
                str(warehouse.resolve()),
                "--request",
                str(path),
            ],
            90,
        )
        captured = Path(result).resolve(strict=True)
        if (
            captured.parent != (root / "snapshots").resolve()
            or captured.suffix != ".json"
        ):
            raise ValueError("foreign snapshot path")
        candidate = Snapshot(captured.read_bytes())
        data = candidate.data
        sid = data["snapshot_id"]
        if (
            sid in existing
            or sid in session.seen
            or sid != captured.stem
            or data["run_id"] != run_id
            or root.name != run_id
            or data.get("request_id", token) != token
            or data["question"] != question
            or any(utc(data[k]) != utc(request[k]) for k in ("start", "end"))
        ):
            raise ValueError("stale capture")
        session.seen.add(sid)
        snap = candidate
        if session.active != token:
            return None
        raw = command(
            [
                "uv",
                "run",
                "--directory",
                str(A2 / "crew"),
                "--locked",
                "python",
                "-m",
                "crew_cli",
                "answer",
                "--snapshot",
                str(captured),
            ],
            1200,
        )
        if hashlib.sha256(captured.read_bytes()).hexdigest() != snap.digest:
            raise ValueError("capture changed")
        response = json.loads(raw)
        view = decode(snap, response)
        diagnostics = [view.diagnostics]
        for log in (root / "agents" / sid).glob("*.json"):
            entry = json.loads(log.read_bytes())
            if entry["digest"] == snap.digest and entry.get("terminal") == response:
                diagnostics.extend(
                    {"draft": e.get("draft"), "feedback": e.get("feedback")}
                    for e in entry["attempts"]
                    if e.get("draft") != response["plan"]
                )
        view = View(
            view.status,
            snap,
            view.plan,
            json.dumps(diagnostics, ensure_ascii=False, indent=2),
        )
    except (
        subprocess.SubprocessError,
        OSError,
        ValueError,
        TypeError,
        LookupError,
        AttributeError,
    ) as exc:
        view = View("error", snap, None, type(exc).__name__)
    return view if session.active == token else None
