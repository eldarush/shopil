"""Send one phase, and publish its file only after Flink and Kafka show that the phase really ended."""

import json
import time
from datetime import UTC, datetime, timedelta

from . import job, observations, producer
from .gateway_contract import RESULTS

ORDER = ("A", "B", "LATE", "C")
# How many results must be closed after each phase, in the order of RESULTS.
CLOSED = {"A": (0, 0, 0, 0), "B": (4, 0, 2, 1), "LATE": (4, 0, 2, 1), "C": (9, 4, 5, 1)}
LATENESS = timedelta(seconds=5)  # The same as the WATERMARK in gateway_contract.py.
TIMEOUT = 90


def run_phase(manifest_path, phase):
    """Send the events of one phase, wait for Flink, check the results and return the path of the phase file."""
    results = manifest_path.parent / "results"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    done = [name for name in ORDER if (results / f"{name}.json").exists()]
    needed = list(ORDER[:ORDER.index(phase)])
    if done != needed:
        raise ValueError(f"Phase {phase} needs exactly the phases {needed} before it, but this run has {done}")

    earlier = [event for name in needed for event in map(producer.to_message, producer.read_phase(name))]
    events = earlier + [producer.to_message(row) for row in producer.read_phase(phase)]
    check_source(manifest, earlier)
    before = closed_rows(observations.sink_messages(manifest))
    if needed:
        known = json.loads((results / "observations" / f"{needed[-1]}.json").read_text(encoding="utf-8"))
        check_unchanged(closed_rows(known["sinks"]), before)
    if (state := observations.flink_progress(manifest)["job_state"]) != "RUNNING":
        raise RuntimeError(f"The job is {state}, so nothing was sent")

    (results / "observations").mkdir(parents=True, exist_ok=True)
    last_event = max(datetime.fromisoformat(event["event_time"]).replace(tzinfo=UTC) for event in events)
    record = {
        "run_id": manifest["run_id"], "phase": phase,
        # Calculated from the CSV. What Flink itself reported is under "flink".
        "calculated_target": {"source_next_offset": len(events), "watermark": producer.utc((last_event - LATENESS).timestamp())},
    }
    try:
        record["sent"] = producer.send_phase(manifest["bootstrap_servers"], manifest["source_topic"], phase)
        record["kafka"] = check_source(manifest, events)[len(earlier):]
        wait_for_flink(manifest, record)
        wait_for_checkpoint(manifest, record)
        record["sinks"] = observations.sink_messages(manifest)
        after = closed_rows(record["sinks"])
        check_unchanged(before, after)
        check_counts(phase, after)
    except Exception as error:
        job.save(results / "observations" / f"{phase}-failed.json", record | {"failed_at": job.now(), "error": str(error)})
        raise
    record["observed_at"] = job.now()
    job.save(results / "observations" / f"{phase}.json", record)
    path = results / f"{phase}.json"
    job.save(path, {
        "run_id": manifest["run_id"], "phase": phase, "observed_at": record["observed_at"],
        "source_next_offset": record["flink"]["source"]["next_offset"],
        "observed_keys": [list(key) for key in after],
        "sink_next_offsets": {manifest["topics"][result]: messages[-1]["offset"] + 1 if messages else 0
                              for result, messages in record["sinks"].items()},
    })
    return path


def check_source(manifest, events):
    """Read the topic back, separately from the producer. It must hold exactly these events, in this order."""
    messages = job.read_topic(manifest["source_topic"])
    if [message["value"] for message in messages] != events:
        raise ValueError(f"The topic holds {len(messages)} events and not the expected {len(events)}. This phase was already "
                         "sent, or something else also sends. Start a new run")
    return messages


def wait_for_flink(manifest, record):
    """Wait until Flink read the last event, and its clock passed all four sinks. Only Flink's own numbers count."""
    target = record["calculated_target"]
    deadline = time.monotonic() + TIMEOUT
    while True:
        record["flink"] = progress = observations.flink_progress(manifest)
        position = progress["source"] and progress["source"]["next_offset"]
        clocks = {result: reading and reading["time"] for result, reading in progress["sink_watermarks"].items()}
        if progress["job_state"] != "RUNNING":
            raise RuntimeError(f"The job is {progress['job_state']}")
        if position == target["source_next_offset"] and set(clocks.values()) == {target["watermark"]}:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"Flink did not finish the phase. Needed: {target}. Flink reports: next offset {position}, clocks {clocks}")
        time.sleep(1)


def wait_for_checkpoint(manifest, record):
    """Wait for a checkpoint that starts from now on. It passes every step behind the events, and makes the sinks send all they hold."""
    record["checkpoint_before"] = first = observations.checkpoints(manifest)
    deadline = time.monotonic() + TIMEOUT
    while True:
        record["checkpoint_after"] = now = observations.checkpoints(manifest)
        if now["last_finished"] > first["last_started"]:
            return
        if time.monotonic() > deadline:
            raise TimeoutError(f"No new checkpoint finished. First: {first}. Last: {now}")
        time.sleep(0.5)


def closed_rows(sinks):
    """Return each result once, by key. Kafka may hold a repeated copy, but never one with other values."""
    rows = {}
    for result, messages in sinks.items():
        for message in messages:
            row = message["value"]
            key = (result, as_utc(row["window_start"]), as_utc(row["window_end"]), row["product_id"])
            if rows.setdefault(key, row) != row:
                raise RuntimeError(f"{key} has two different results: {rows[key]} and {row}")
    return rows


def check_unchanged(before, after):
    changed = {key: (row, after.get(key)) for key, row in before.items() if after.get(key) != row}
    if changed:
        raise RuntimeError(f"Results that were already closed have changed: {changed}")


def check_counts(phase, rows):
    needed = dict(zip(RESULTS, CLOSED[phase]))
    found = {result: sum(key[0] == result for key in rows) for result in RESULTS}
    if found != needed:
        raise RuntimeError(f"Phase {phase} must close {needed}, but the topics hold {found}: {sorted(rows)}")


def as_utc(text):
    return producer.utc(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp())
