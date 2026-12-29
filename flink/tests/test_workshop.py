"""Offline checks of the pinned course workshop. They do not replace a live run."""

import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

import pytest

FLINK = Path(__file__).parents[1]
WORKSHOP = FLINK / "course_reference" / "flink_workshop"
sys.path.insert(0, str(WORKSHOP))
import docker_flink  # noqa: E402


@pytest.fixture
def lab(tmp_path, monkeypatch):
    monkeypatch.setattr(docker_flink, "ROOT", tmp_path)
    (tmp_path / "input").mkdir()
    (tmp_path / "input" / "events.csv").write_bytes((WORKSHOP / "input" / "events.csv").read_bytes())
    lab = docker_flink.DockerLab.open()
    monkeypatch.setattr(lab, "wait_running", lambda *a, **k: pytest.fail("the phase was not refused"))
    return lab


def test_every_file_matches_the_pinned_revision():
    expected = json.loads((FLINK / "course-manifest.json").read_text(encoding="utf-8"))["sha256"]
    actual = {name: hashlib.sha256((WORKSHOP / name).read_bytes()).hexdigest() for name in expected}
    assert len(expected) == 23
    assert actual == expected


def test_expected_windows_count_only_human_edits_that_arrived_in_time():
    # e08 arrives after its window closed. The window of e12 never closes.
    counted = [e for e in docker_flink.load_events() if not e["bot"] and e["event_id"] not in {"e08", "e12"}]
    counts = Counter((e["event_time"][:16] + ":00.000", e["wiki"]) for e in counted)
    expected = json.loads((WORKSHOP / "input" / "expected_windows.json").read_text(encoding="utf-8"))
    assert counts == {(row["window_start"], row["wiki"]): row["edits"] for row in expected}


def test_a_phase_cannot_be_skipped(lab):
    with pytest.raises(RuntimeError, match="A, B, LATE, C"):
        lab.send_phase("B")


def test_a_phase_cannot_be_sent_twice(lab):
    lab.state["phases"] = {"A": {"status": "sent"}}
    with pytest.raises(RuntimeError, match="כבר נשלח"):
        lab.send_phase("A")


def test_the_late_event_waits_for_the_first_window(lab):
    lab.state["phases"] = {"A": {"status": "sent"}, "B": {"status": "sent"}}
    with pytest.raises(RuntimeError, match="החלון הראשון"):
        lab.send_phase("LATE")
