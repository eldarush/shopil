"""What Flink and Kafka themselves report about a run. Nothing here is calculated from what should happen."""

import re
from datetime import UTC, datetime
from urllib.parse import quote

from . import job

SINK_WATERMARK = re.compile(r"\.sink_(\w+)\[\d+\]__Writer\.currentInputWatermark$")


def flink_progress(manifest):
    """Read how far this run's own job has come. A reading that Flink does not give stays None.

    The name of the offset metric holds the topic and the partition, so another run's reader cannot be mistaken for ours.
    Flink refreshes these numbers every few seconds: they can be behind the truth, but never ahead of it.
    """
    details = job.flink(f"/jobs/{manifest['job_id']}")
    offset = f".KafkaSourceReader.topic.{manifest['source_topic']}.partition.0.currentOffset"
    source, watermarks = None, dict.fromkeys(manifest["topics"])
    for step in details["vertices"]:
        path = f"/jobs/{manifest['job_id']}/vertices/{step['id']}/metrics"
        names = [metric["id"] for metric in job.flink(path)]
        names = [name for name in names if name.endswith(offset) or SINK_WATERMARK.search(name)]
        for metric in job.flink(f"{path}?get={quote(','.join(names))}") if names else []:
            reading = {"operator": step["name"], "operator_id": step["id"], "metric": metric["id"], "raw": metric["value"]}
            if sink := SINK_WATERMARK.search(metric["id"]):
                watermarks[sink[1]] = reading | {"unit": "UTC milliseconds", "time": as_time(int(metric["value"]))}
            else:
                # The reading is the offset of the last event that was read, so the next one is one higher.
                source = reading | {"unit": "offset of the last event read", "topic": manifest["source_topic"],
                                    "partition": 0, "next_offset": int(metric["value"]) + 1}
    return {"observed_at": job.now(), "job_id": manifest["job_id"], "job_state": details["state"],
            "source": source, "sink_watermarks": watermarks}


def checkpoints(manifest):
    """Return the newest checkpoint that has started and the newest that has finished."""
    report = job.flink(f"/jobs/{manifest['job_id']}/checkpoints")
    finished = report["latest"]["completed"]
    return {"observed_at": job.now(), "last_started": max((entry["id"] for entry in report["history"]), default=0),
            "last_finished": finished["id"] if finished else 0}


def sink_messages(manifest):
    """Read everything that is in the four result topics now."""
    return {result: job.read_topic(topic) for result, topic in manifest["topics"].items()}


def as_time(milliseconds):
    if milliseconds < 0:  # Flink's value before the first event.
        return None
    return datetime.fromtimestamp(milliseconds / 1000, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
