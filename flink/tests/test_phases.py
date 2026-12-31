"""The barrier between the phases, against a pretend Flink that can lag, stop, or give wrong results."""

import json
from datetime import UTC, datetime, timedelta
from urllib.parse import unquote

import pytest
from shopil_flink import job, observations, phases, producer
from shopil_flink.gateway_contract import RESULTS

REFERENCE = json.loads((producer.EVENTS.parent / "shopil_reference_checks.json").read_text(encoding="utf-8"))["expected_by_phase"]
NAMES = dict(zip(RESULTS, ("minute_windows", "five_minute_windows", "top2", "alerts")))
OFFSET = "0.Source__shopil_events.KafkaSourceReader.topic.{}.partition.0.currentOffset"


class PretendFlink:
    """Answers like Flink's REST API and holds the topics. `reads_until` keeps Flink behind Kafka."""

    def __init__(self, manifest):
        self.manifest, self.reads_until, self.state, self.checkpoint, self.stuck = manifest, 99, "RUNNING", 5, False
        self.source, self.results = [], {result: [] for result in RESULTS}
        self.reader_topic = manifest["source_topic"]

    def send(self, bootstrap, topic, phase):
        rows = [producer.to_message(row) for row in producer.read_phase(phase)]
        self.source += rows
        for result, name in NAMES.items():
            self.results[result] += REFERENCE[phase][name][len(self.results[result]):]
        return [{"event_id": row["event_id"], "sent_at": job.now()} for row in rows]

    def read_topic(self, topic):
        values = self.source if topic == self.manifest["source_topic"] else self.results[topic.removeprefix("shopil_run-1_")]
        return [{"offset": offset, "kafka_time_ms": 0, "value": value} for offset, value in enumerate(values)]

    def flink(self, path):
        read = self.source[:self.reads_until]
        clock = max(datetime.fromisoformat(row["event_time"]).replace(tzinfo=UTC) for row in read) - timedelta(seconds=5) if read else None
        metrics = {OFFSET.format(self.reader_topic): len(read) - 1}
        metrics |= {f"0.sink_{result}[9]__Writer.currentInputWatermark": int(clock.timestamp() * 1000) if clock else -2**63 for result in RESULTS}
        if path.endswith("/checkpoints"):
            self.checkpoint += not self.stuck
            return {"history": [{"id": self.checkpoint}], "latest": {"completed": {"id": self.checkpoint - 1}}}
        if "/metrics" in path:
            asked = unquote(path.partition("?get=")[2])
            return [{"id": name, "value": str(value)} for name, value in metrics.items() if not asked or name in asked.split(",")]
        return {"state": self.state, "vertices": [{"id": "v1", "name": "everything"}]}


@pytest.fixture
def lab(tmp_path, monkeypatch):
    path = tmp_path / "run-1" / "manifest.json"
    path.parent.mkdir()
    manifest = {"run_id": "run-1", "job_id": "job-1", "bootstrap_servers": "kafka", "source_topic": "shopil_run-1_events",
                "topics": {result: f"shopil_run-1_{result}" for result in RESULTS}}
    path.write_text(json.dumps(manifest), encoding="utf-8")
    pretend = PretendFlink(manifest)
    pretend.path = path
    monkeypatch.setattr(job, "flink", pretend.flink)
    monkeypatch.setattr(job, "read_topic", pretend.read_topic)
    monkeypatch.setattr(producer, "send_phase", pretend.send)
    monkeypatch.setattr(phases, "TIMEOUT", 0.05)
    monkeypatch.setattr(phases.time, "sleep", lambda seconds: None)
    return pretend


def run(lab, *names):
    for name in names:
        path = phases.run_phase(lab.path, name)
    return json.loads(path.read_text(encoding="utf-8"))


def assert_refused(lab, phase, error, match):
    """The phase must fail without a phase file, so that the next one stays blocked too."""
    with pytest.raises(error, match=match):
        phases.run_phase(lab.path, phase)
    assert not (lab.path.parent / "results" / f"{phase}.json").exists()


def test_the_four_files_hold_positions_and_keys(lab):
    files = [run(lab, name) for name in phases.ORDER]
    assert [file["source_next_offset"] for file in files] == [15, 16, 18, 25]
    assert [len(file["observed_keys"]) for file in files] == [0, 7, 7, 19]
    assert files[0]["sink_next_offsets"] == {topic: 0 for topic in lab.manifest["topics"].values()}
    assert files[1]["observed_keys"][0] == ["metrics_1m", "2026-01-15T10:00:00.000Z", "2026-01-15T10:01:00.000Z", 5]
    record = json.loads((lab.path.parent / "results/observations/LATE.json").read_text(encoding="utf-8"))
    assert [message["value"]["event_id"] for message in record["kafka"]] == ["s016", "s017"]
    assert files[1]["observed_at"] <= record["sent"][0]["sent_at"] <= record["flink"]["observed_at"] <= record["observed_at"]


def test_kafka_has_the_late_events_but_flink_did_not_read_them(lab):
    """The results are the same either way, so only Flink's own position shows the difference."""
    run(lab, "A", "B")
    lab.reads_until = 16
    assert_refused(lab, "LATE", TimeoutError, "Flink reports: next offset 16")
    assert len(lab.source) == 18
    assert_refused(lab, "C", ValueError, "Phase C needs exactly")
    failed = json.loads((lab.path.parent / "results/observations/LATE-failed.json").read_text(encoding="utf-8"))
    assert failed["flink"]["source"]["raw"] == "15" and failed["calculated_target"]["source_next_offset"] == 18


def test_the_reader_of_another_run_proves_nothing(lab):
    lab.reader_topic = "shopil_run-2_events"
    assert_refused(lab, "A", TimeoutError, "next offset None")


def test_a_clock_that_did_not_reach_one_sink_blocks_the_phase(lab, monkeypatch):
    original = lab.flink
    monkeypatch.setattr(job, "flink", lambda path: [
        metric | {"value": "0"} if "sink_alerts_1m" in metric["id"] else metric for metric in original(path)]
        if "/metrics" in path else original(path))
    assert_refused(lab, "A", TimeoutError, "'alerts_1m': '1970")


def test_without_a_new_checkpoint_the_sinks_may_still_hold_results(lab):
    lab.stuck = True
    assert_refused(lab, "A", TimeoutError, "No new checkpoint")


def test_a_missing_result_in_b_blocks_late(lab, monkeypatch):
    run(lab, "A")
    original = lab.send

    def send(*args):
        receipts = original(*args)
        lab.results["alerts_1m"].clear()
        return receipts
    monkeypatch.setattr(producer, "send_phase", send)
    assert_refused(lab, "B", RuntimeError, "must close")
    assert_refused(lab, "LATE", ValueError, "Phase LATE needs exactly")


@pytest.mark.parametrize("change, error", [
    (lambda rows: rows.append(rows[0] | {"order_count": 99}), "two different results"),
    (lambda rows: rows.append(rows[0] | {"product_id": 99}), "must close"),
])
def test_a_late_event_that_changes_or_adds_a_result_is_refused(lab, monkeypatch, change, error):
    run(lab, "A", "B")
    original = lab.send
    monkeypatch.setattr(producer, "send_phase", lambda *args: (original(*args), change(lab.results["metrics_1m"]))[0])
    assert_refused(lab, "LATE", RuntimeError, error)


def test_a_repeated_copy_of_the_same_result_is_allowed(lab):
    run(lab, "A", "B")
    lab.results["alerts_1m"] *= 2
    late = run(lab, "LATE")
    assert len(late["observed_keys"]) == 7
    assert late["sink_next_offsets"]["shopil_run-1_alerts_1m"] == 2


@pytest.mark.parametrize("before, phase", [([], "B"), (["A"], "LATE"), (["A"], "A"), (["A", "B"], "C")])
def test_a_skipped_or_repeated_phase_sends_nothing(lab, before, phase):
    for name in before:
        run(lab, name)
    sent = len(lab.source)
    with pytest.raises(ValueError, match="needs exactly"):
        phases.run_phase(lab.path, phase)
    assert len(lab.source) == sent


def test_a_phase_that_failed_after_sending_is_not_sent_again(lab):
    lab.reads_until = 3
    assert_refused(lab, "A", TimeoutError, "next offset 3")
    lab.reads_until = 99
    assert_refused(lab, "A", ValueError, "already sent")
    assert len(lab.source) == 15


def test_closed_results_that_changed_since_the_last_phase_stop_the_next_one(lab):
    run(lab, "A", "B")
    lab.results["metrics_1m"][0] = lab.results["metrics_1m"][0] | {"order_count": 99}
    assert_refused(lab, "LATE", RuntimeError, "have changed")
    assert len(lab.source) == 16


def test_nothing_is_sent_to_a_job_that_stopped(lab):
    lab.state = "FAILED"
    assert_refused(lab, "A", RuntimeError, "The job is FAILED, so nothing was sent")
    assert lab.source == []


def test_raw_readings_are_kept_with_their_unit(lab):
    run(lab, "A")
    progress = observations.flink_progress(lab.manifest)
    assert progress["source"]["raw"] == "14" and progress["source"]["next_offset"] == 15
    assert {reading["time"] for reading in progress["sink_watermarks"].values()} == {"2026-01-15T10:00:59.000Z"}
    assert all(reading["raw"] == "1768471259000" for reading in progress["sink_watermarks"].values())
