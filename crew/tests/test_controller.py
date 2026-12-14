import json
from concurrent.futures import ThreadPoolExecutor

import pytest

from shopil_crew.controller import answer
from shopil_crew.runtime import run_attempt


def simulate(monkeypatch, verdicts):
    def generate(prompt, schema):
        if "is_acceptable" in schema["properties"]:
            verdict = next(verdicts)
            if isinstance(verdict, Exception):
                raise verdict
            return {"feedback": "verdict", "is_acceptable": verdict}
        return {k: v["enum"][0] for k, v in schema["properties"].items()}

    monkeypatch.setattr("shopil_crew.runtime.generate", generate)


@pytest.mark.parametrize(
    ("verdicts", "status"),
    [
        ([True], "approved"),
        ([False, True], "approved"),
        ([False] * 3, "rejected"),
        (["yes"], "error"),
        ([TimeoutError()], "error"),
    ],
)
def test_controller(snap, monkeypatch, tmp_path, verdicts, status):
    simulate(monkeypatch, iter(verdicts))
    response = answer(snap, tmp_path, runner=lambda *a: run_attempt(*a))
    log = json.loads(next(tmp_path.rglob("*.json")).read_bytes())
    assert response["status"] == status
    assert bool(response["plan"]) == bool(log["history"]) == (status == "approved")
    assert len(log["attempts"]) == len(verdicts)
    for i, e in enumerate(log["attempts"]):
        assert e["digest"] == snap.digest
        assert e["model_calls"] == ["Analyst", "Actor", "Critic"]
        assert len(e["receipts"]) == 4
        if i:
            assert e["previous"] == {
                "draft": log["attempts"][i - 1]["draft"],
                "feedback": "verdict",
            }
    if status != "approved":
        print(json.dumps(log, ensure_ascii=False))


def test_barriers(snap, tmp_path, monkeypatch):
    simulate(monkeypatch, iter([True]))
    one, two = tmp_path / "one", tmp_path / "two"
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(
            answer, snap, tmp_path, one, timeout=8, runner=lambda *a: run_attempt(*a)
        )
        second = pool.submit(answer, snap, tmp_path, two, timeout=0.25)
        assert second.result()["status"] == "error"
        assert (one / "ready").exists()
        (one / "release").touch()
        assert first.result()["status"] == "approved"
    assert answer(snap, tmp_path, one)["status"] == "error"


def test_tool_budget(snap):
    from shopil_crew.evidence import bind

    tool = bind(snap, "Critic", 1, [])[0]
    for _ in range(4):
        tool.run(snapshot_id="synthetic-1")
    with pytest.raises(RuntimeError, match="limit"):
        tool.run(snapshot_id="synthetic-1")
