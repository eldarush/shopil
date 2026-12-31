"""The whole path: the 25 events, Kafka, Flink, the consumer in data_access, SQLite, and the reference file."""

import json
import subprocess
import time
import uuid

import pytest
from shopil_flink import job, producer

ROOT = producer.EVENTS.parents[1]
REFERENCE = ROOT / "input" / "shopil_reference_checks.json"
NAMES = {"metrics_1m": "minute_windows", "metrics_5m": "five_minute_windows", "top2_1m": "top2", "alerts_1m": "alerts"}


@pytest.fixture
def python():
    """The Python of data_access. It is started directly, because stopping uv would leave it running."""
    return subprocess.run(["uv", "run", "--project", "data_access", "--locked", "python", "-c", "import sys; print(sys.executable)"],
                          cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()


def write_phase_file(run, manifest, phase, source_next_offset, counts):
    """Stand-in for the `phase` command of SHOPIL-61: wait for the results, and record what is in Kafka."""
    deadline = time.monotonic() + 30
    while True:
        rows = {result: job.read_topic(topic) for result, topic in manifest["topics"].items()}
        if {result: len(found) for result, found in rows.items()} == counts or time.monotonic() > deadline:
            break
        time.sleep(0.5)
    time.sleep(2)  # A result too many would arrive about now.
    rows = {result: job.read_topic(topic) for result, topic in manifest["topics"].items()}
    job.save(run / "results" / f"{phase}.json", {
        "run_id": manifest["run_id"], "phase": phase, "observed_at": job.now(), "source_next_offset": source_next_offset,
        "observed_keys": [[result, *(row["value"][name] for name in ("window_start", "window_end", "product_id"))]
                          for result, found in rows.items() for row in found],
        "sink_next_offsets": {manifest["topics"][result]: len(found) for result, found in rows.items()}})


def test_all_four_phases_reach_sqlite_as_the_reference_says(running, python, tmp_path):
    run = tmp_path / f"test-{uuid.uuid4().hex[:8]}"
    path = run / "manifest.json"
    reference = json.loads(REFERENCE.read_text(encoding="utf-8"))["expected_by_phase"]
    consumer = None
    try:
        job.start(path)
        manifest = json.loads(path.read_text(encoding="utf-8"))
        (run / "results").mkdir()
        with (run / "consumer.log").open("w", encoding="utf-8") as log:
            consumer = subprocess.Popen([python, "-m", "data_access.evidence_cli", "consume", "--manifest", str(path)],
                                        cwd=ROOT, stdout=log, stderr=log)
        deadline = time.monotonic() + 60
        while not (run / "consumer-ready.json").exists():
            assert consumer.poll() is None and time.monotonic() < deadline, (run / "consumer.log").read_text(encoding="utf-8")
            time.sleep(0.2)

        sent = 0
        for phase in ("A", "B", "LATE", "C"):
            sent += len(producer.send_phase(job.KAFKA, manifest["source_topic"], phase))
            counts = {result: len(reference[phase][name]) for result, name in NAMES.items()}
            write_phase_file(run, manifest, phase, job.wait_until_read(manifest, sent), counts)

        done = subprocess.run([python, "-m", "data_access.compare_phases", str(run), "--reference", str(REFERENCE),
                               "--output", str(run / "differences.json"), "--wait", "20"], cwd=ROOT, capture_output=True, text=True)
        assert done.returncode == 0, done.stdout + done.stderr + (run / "consumer.log").read_text(encoding="utf-8")
    finally:
        if consumer:
            consumer.terminate()
            consumer.wait(30)
        if (run / "flink").exists():
            job.cleanup(path)
