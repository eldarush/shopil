"""Offline checks of the pinned course workshop. A live run is separate evidence."""

import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

FLINK = Path(__file__).resolve().parents[1]
WORKSHOP = FLINK / "course_reference" / "flink_workshop"


@pytest.fixture(scope="module")
def workshop():
    spec = importlib.util.spec_from_file_location("workshop_docker_flink", WORKSHOP / "docker_flink.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def lab(workshop, tmp_path, monkeypatch):
    state = {
        "run_id": "test",
        "gateway_url": "http://gateway.invalid",
        "flink_rest_url": "http://flink.invalid",
        "bootstrap_servers": "kafka.invalid:1",
        "internal_bootstrap_servers": "kafka.invalid:1",
        "source_topic": "flink_lesson_test_events",
        "sink_topic": "flink_lesson_test_windows",
        "input_sha256": hashlib.sha256((WORKSHOP / "input" / "events.csv").read_bytes()).hexdigest(),
        "phases": {},
    }

    def no_kafka(*args, **kwargs):
        raise AssertionError("Kafka must not be contacted")

    monkeypatch.setattr(workshop, "Producer", no_kafka)
    monkeypatch.setattr(workshop, "AdminClient", no_kafka)
    return workshop.DockerLab(state, tmp_path)


def test_workshop_matches_pinned_revision():
    expected = json.loads((FLINK / "course-manifest.json").read_text(encoding="utf-8"))["git_blob_sha1"]
    for name, sha in expected.items():
        data = (WORKSHOP / name).read_bytes()
        assert hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest() == sha, name


def test_expected_windows_follow_from_on_time_human_edits(workshop):
    counts = {}
    for row in workshop.load_events():
        # e08 is sent after its window closed; e12 belongs to a window that stays open.
        if row["bot"] or row["event_id"] in {"e08", "e12"}:
            continue
        key = (row["event_time"][11:16], row["wiki"])
        counts[key] = counts.get(key, 0) + 1
    assert counts == {("10:00", "enwiki"): 2, ("10:00", "hewiki"): 2, ("10:01", "enwiki"): 3, ("10:01", "hewiki"): 1}


def test_phases_cannot_be_skipped(lab):
    with pytest.raises(RuntimeError):
        lab.send_phase("B")


def test_late_requires_verified_first_window(lab):
    lab.state["phases"] = {"A": {"status": "sent"}, "B": {"status": "sent"}}
    with pytest.raises(RuntimeError):
        lab.send_phase("LATE")


def test_cleanup_refuses_foreign_topic(lab):
    lab.state["sink_topic"] = "someone_elses_topic"
    with pytest.raises(RuntimeError):
        lab.cleanup()
