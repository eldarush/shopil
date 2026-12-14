import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

import shopil_crew.ui_adapter as ui
from shopil_crew.evidence import facts
from shopil_crew.policy import plan_for


@pytest.fixture
def commands(data, tmp_path, monkeypatch):
    root = tmp_path / data["run_id"]
    (root / "snapshots").mkdir(parents=True)
    manifest = root / "manifest.json"
    manifest.write_text(json.dumps({"run_id": root.name}))
    state = {"status": "approved", "captures": 0}

    def fake(args, timeout):
        repo = Path(__file__).resolve().parents[2]
        assert ui.ROOT == repo
        if "capture" in args:
            assert args[2:4] == ["--project", str(repo / "data_access")]
            assert args[7] == "data_access.evidence_cli"
            state["captures"] += 1
            request = json.loads(Path(args[-1]).read_bytes())
            sid = request["request_id"]
            if state.get("missing_id"):
                del request["request_id"]
            path = root / "snapshots" / (sid + ".json")
            path.write_text(
                json.dumps({**data, **request, "snapshot_id": sid}), encoding="utf-8"
            )
            return str(path)
        assert args[2:4] == ["--directory", str(repo / "crew")]
        assert args[7] == "shopil_crew"
        path = Path(args[-1])
        d = json.loads(path.read_bytes())
        records = [{"family": k, **r} for k, r in facts(d)]
        if d["question"] == "ראשונה":
            state["waiting"].set()
            assert state["release"].wait(5)
        action = state["status"]
        if action == "timeout":
            raise subprocess.TimeoutExpired("test", timeout)
        if action == "bad":
            return "not json"
        if action == "verdict":
            return '{"is_acceptable":true,"feedback":"ok"}'
        response = {
            "snapshot_id": "wrong" if action == "foreign" else path.stem,
            "status": "approved" if action in ("foreign", "missing") else action,
            "feedback": "test",
            "plan": None,
        }
        if action in ("approved", "stale"):
            response["plan"] = plan_for(
                d, records, [(5, "high", "review")]
            ).model_dump()
            if action == "stale":
                response["status"] = "rejected"
        print(
            json.dumps([d["request_id"], d["question"], response], ensure_ascii=False)
        )
        if action == "rejected":
            folder = root / "agents" / path.stem
            folder.mkdir(parents=True)
            (folder / "rejection.json").write_text(
                json.dumps(
                    {
                        "digest": ui.Snapshot(path.read_bytes()).digest,
                        "terminal": response,
                        "attempts": [
                            {"draft": "private proposal", "feedback": "review only"}
                        ],
                    }
                )
            )
        return json.dumps(response)

    monkeypatch.setattr(ui, "command", fake)
    return state, lambda session, q="מה נדרש?": ui.ask(
        session, manifest, root / "history", q, data["start"], data["end"]
    )


def test_no_stale_plan(commands):
    state, ask = commands
    session = ui.Session()
    assert ask(session).plan
    for i, status in enumerate(
        [
            "rejected",
            "error",
            "stale",
            "timeout",
            "bad",
            "foreign",
            "missing",
            "verdict",
        ],
        2,
    ):
        state["status"] = status
        result = ask(session)
        assert result.plan is None and result.status == (
            "rejected" if status == "rejected" else "error"
        )
        assert state["captures"] == i
        assert "private proposal" not in result.diagnostics


def test_order(commands):
    state, ask = commands
    state.update(waiting=Event(), release=Event())
    session = ui.Session()
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(ask, session, "ראשונה")
        assert state["waiting"].wait(4)
        second = ask(session)
        other = ask(ui.Session())
        state["release"].set()
        assert first.result() is None
        assert second.plan.snapshot_id != other.plan.snapshot_id
        assert second.snapshot.data["products"][1]["revenue"] == "9.90"
        assert second.snapshot.data["rows"][1]["order_amount_cents"] == 725


def test_missing_request_id(commands):
    state, ask = commands
    state["missing_id"] = True
    result = ask(ui.Session())
    assert result.status == "error" and result.plan is None and result.snapshot is None
