"""The whole path: the 25 events, Kafka, Flink, the consumer in data_access, SQLite, and the reference file."""

import subprocess
import time
import uuid

import pytest
from shopil_flink import job, phases, producer

ROOT = producer.EVENTS.parents[1]
REFERENCE = ROOT / "input" / "shopil_reference_checks.json"


@pytest.fixture
def python():
    """The Python of data_access. It is started directly, because stopping uv would leave it running."""
    return subprocess.run(["uv", "run", "--project", "data_access", "--locked", "python", "-c", "import sys; print(sys.executable)"],
                          cwd=ROOT, capture_output=True, text=True, check=True).stdout.strip()


def test_all_four_phases_reach_sqlite_as_the_reference_says(running, python, tmp_path):
    run = tmp_path / f"test-{uuid.uuid4().hex[:8]}"
    path = run / "manifest.json"
    consumer = None
    try:
        job.start(path)
        with (run / "consumer.log").open("w", encoding="utf-8") as log:
            consumer = subprocess.Popen([python, "-m", "data_access.evidence_cli", "consume", "--manifest", str(path)],
                                        cwd=ROOT, stdout=log, stderr=log)
        deadline = time.monotonic() + 60
        while not (run / "consumer-ready.json").exists():
            assert consumer.poll() is None and time.monotonic() < deadline, (run / "consumer.log").read_text(encoding="utf-8")
            time.sleep(0.2)

        for phase in phases.ORDER:
            phases.run_phase(path, phase)

        done = subprocess.run([python, "-m", "data_access.compare_phases", str(run), "--reference", str(REFERENCE),
                               "--output", str(run / "differences.json"), "--wait", "20"], cwd=ROOT, capture_output=True, text=True)
        assert done.returncode == 0, done.stdout + done.stderr + (run / "consumer.log").read_text(encoding="utf-8")
    finally:
        if consumer:
            consumer.terminate()
            consumer.wait(30)
        if (run / "flink").exists():
            job.cleanup(path)
