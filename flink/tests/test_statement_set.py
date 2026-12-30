"""Start and remove real jobs."""

import json
import uuid

import pytest
from confluent_kafka.admin import AdminClient
from shopil_flink import gateway_contract as contract
from shopil_flink import job
from shopil_flink.producer import send_phase


def topics_of(run):
    return {name for name in AdminClient({"bootstrap.servers": job.KAFKA}).list_topics(timeout=15).topics
            if name.startswith(f"shopil_{run.name}_")}


@pytest.fixture
def new_run(running, tmp_path):
    """Return paths for new runs, and remove them all in the end."""
    runs = []

    def path():
        runs.append(tmp_path / f"test-{uuid.uuid4().hex[:8]}")
        return runs[-1]
    yield path
    for run in runs:
        if (run / "flink").exists():
            job.cleanup(run / "manifest.json")


def test_two_runs_do_not_touch_each_other(new_run):
    first, second = new_run(), new_run()
    ids = [job.start(run / "manifest.json") for run in (first, second)]
    assert ids[0] != ids[1]
    manifest = json.loads((first / "manifest.json").read_text(encoding="utf-8"))
    assert topics_of(first) == {manifest["source_topic"], *manifest["topics"].values()}
    # One job writes all four results.
    steps = " ".join(step["name"] for step in json.loads((first / "flink" / "job.json").read_text(encoding="utf-8"))["vertices"])
    assert all(f"sink_{result}" in steps for result in contract.RESULTS)

    sent = [len(send_phase(job.KAFKA, manifest["source_topic"], phase)) for phase in ("A", "B")]
    assert job.wait_until_read(manifest, 16) == 16
    done = job.cleanup(first / "manifest.json")
    assert done["stopped_jobs"] == [ids[0]] and topics_of(first) == set()
    saved = json.loads((first / "flink" / "topics.json").read_text(encoding="utf-8"))
    assert len(saved[manifest["source_topic"]]) == sum(sent) == 16
    assert job.cleanup(first / "manifest.json") == done

    assert [job.flink(f"/jobs/{job_id}")["state"] for job_id in ids] == ["CANCELED", "RUNNING"]
    assert len(topics_of(second)) == 5


def test_a_topic_from_another_run_stops_the_start_and_survives_the_cleanup(new_run, tmp_path):
    run = new_run()
    foreign = f"shopil_{run.name}_top2_1m"
    job.create_topics([foreign], record=tmp_path / "foreign.json")
    try:
        with pytest.raises(RuntimeError, match="already exists"):
            job.start(run / "manifest.json")
        assert not (run / "manifest.json").exists()
        assert len(topics_of(run)) == 5
        assert job.cleanup(run / "manifest.json")["stopped_jobs"] == []
        assert topics_of(run) == {foreign}
    finally:
        job.delete_topics([foreign])


@pytest.mark.parametrize("name, old, new, error", [
    # Flink accepts this one, because both columns are BIGINT.
    ("11_insert_metrics_1m.sql", "review_count, negative_review_count,", "negative_review_count, review_count,", "sink_metrics_1m expects"),
    # Without its event time a column cannot be used for windows.
    ("02_unique_events.sql", "SELECT event_id, kind, event_time,", "SELECT event_id, kind, CAST(event_time AS TIMESTAMP(3)) AS event_time,", "time attribute"),
])
def test_the_real_flink_leaves_nothing_behind_after_wrong_sql(new_run, monkeypatch, tmp_path, name, old, new, error):
    views, selects = contract.read_sql()
    text = (contract.SQL / name).read_text(encoding="utf-8")
    assert old in text
    folder = tmp_path / "sql"
    folder.mkdir()
    for path in contract.SQL.glob("*.sql"):
        (folder / path.name).write_text(path.read_text(encoding="utf-8").replace(old, new) if path.name == name
                                        else path.read_text(encoding="utf-8"), encoding="utf-8")
    original = contract.read_sql
    monkeypatch.setattr(contract, "read_sql", lambda: original(folder))
    run = new_run()
    with pytest.raises((ValueError, RuntimeError), match=error):
        job.start(run / "manifest.json")
    assert topics_of(run) == set() and not (run / "manifest.json").exists()
