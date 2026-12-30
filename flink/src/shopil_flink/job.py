"""Start one Flink job for a new run, and remove exactly what that run created."""

import json
import os
import re
import time
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import requests
from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from . import gateway_contract as contract
from .gateway import Gateway

KAFKA = "127.0.0.1:29094"
KAFKA_INSIDE_DOCKER = "kafka:19092"
GATEWAY = "http://127.0.0.1:18083"
FLINK = "http://127.0.0.1:18081"
COURSE = Path(__file__).parents[2] / "course-manifest.json"


def start(manifest_path):
    """Check everything, create the topics, start the job, and only then publish the manifest. Sends no events."""
    run = manifest_path.parent
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", run.name):
        raise ValueError(f"The run folder's name is the run ID, and {run.name!r} is not a valid one")
    name = f"shopil_{run.name}"
    source, topics = f"{name}_events", {result: f"{name}_{result}" for result in contract.RESULTS}
    views, selects = contract.read_sql()
    block = contract.statement_set(selects)
    setup = [contract.source_table(source, KAFKA_INSIDE_DOCKER, name),
             *(contract.sink_table(result, topic, KAFKA_INSIDE_DOCKER) for result, topic in topics.items()), *views]

    if (run / "flink").exists():
        raise ValueError(f"{run} was already started. Use a new folder for a new run")

    with closing(Gateway(GATEWAY, name)) as gateway:
        (run / "flink").mkdir(parents=True)
        (run / "flink" / "job.sql").write_text(";\n\n".join([*setup, f"EXECUTE {block}"]) + ";\n", encoding="utf-8")
        for statement in setup:
            gateway.query(statement)
        for result, select in selects.items():
            contract.check_columns(gateway, result, select)
        (run / "flink" / "plan.txt").write_text(contract.check_plan(gateway, block), encoding="utf-8")

        create_topics([source, *topics.values()], record=run / "flink" / "created-topics.json")
        job_id = gateway.query(f"EXECUTE {block}")[0]["job id"]
        save(run / "flink" / "job.json", wait_until_running(job_id))
        save(manifest_path, {
            "schema_version": 1,
            "run_id": run.name,
            "bootstrap_servers": KAFKA,
            "internal_bootstrap_servers": KAFKA_INSIDE_DOCKER,
            "source_topic": source,
            "topics": topics,
            "job_id": job_id,
            "session": gateway.session,
            "flink_version": gateway.request("GET", "/v1/info")["version"],
            "workshop_revision": json.loads(COURSE.read_text(encoding="utf-8"))["revision"],
            "run_directory": str(run),
            "started_at": now(),
        })
    return job_id


def cleanup(manifest_path):
    """Save what is in the run's topics, stop its job and delete its topics. Works after a failed start too."""
    folder = manifest_path.parent / "flink"
    if not folder.exists():
        raise ValueError(f"{manifest_path.parent} was never started, so there is nothing to clean")
    if (folder / "cleanup.json").exists():
        return json.loads((folder / "cleanup.json").read_text(encoding="utf-8"))
    record = folder / "created-topics.json"
    created = json.loads(record.read_text(encoding="utf-8")) if record.exists() else []
    existing = AdminClient({"bootstrap.servers": KAFKA}).list_topics(timeout=15).topics
    topics = [topic for topic in created if topic in existing]
    save(folder / "topics.json", {topic: read_topic(topic) for topic in topics})

    # Without topics of its own the run has no job. A job with this name then belongs to another folder.
    jobs = [job for job in flink("/jobs/overview")["jobs"] if created and job["name"] == f"shopil_{manifest_path.parent.name}"]
    save(folder / "job-before-cleanup.json", [flink(f"/jobs/{job['jid']}") for job in jobs])
    for job in jobs:
        stop(job["jid"])
    delete_topics(topics)
    done = {"cleaned_at": now(), "stopped_jobs": [job["jid"] for job in jobs], "deleted_topics": topics}
    save(folder / "cleanup.json", done)
    return done


def create_topics(names, record):
    """Create new topics and list in `record` only the ones that this call created."""
    admin = AdminClient({"bootstrap.servers": KAFKA})
    created, errors = [], []
    for name, future in admin.create_topics([NewTopic(name, 1, 1) for name in names]).items():
        try:
            future.result(30)
            created.append(name)
        except KafkaException as error:
            errors.append(f"{name}: {error}")
    save(record, created)
    if errors:
        raise RuntimeError(f"Could not create all topics. {errors}")
    deadline = time.monotonic() + 30
    while not set(names) <= admin.list_topics(timeout=15).topics.keys():
        if time.monotonic() > deadline:
            raise TimeoutError("Kafka does not list the new topics")
        time.sleep(0.2)


def delete_topics(names):
    admin = AdminClient({"bootstrap.servers": KAFKA})
    for future in admin.delete_topics(names).values() if names else []:
        future.result(30)


def read_topic(topic):
    """Return every message that is in the topic now."""
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": f"{topic}-reader", "enable.auto.commit": False})
    try:
        first, end = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=15)
        consumer.assign([TopicPartition(topic, 0, first)])
        messages = []
        deadline = time.monotonic() + 30
        while len(messages) < end - first:
            if time.monotonic() > deadline:
                raise TimeoutError(f"Read only {len(messages)} of {end - first} messages from {topic}")
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            messages.append({"offset": message.offset(), "kafka_time_ms": message.timestamp()[1],
                             "value": json.loads(message.value())})
        return messages
    finally:
        consumer.close()


def wait_until_running(job_id):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        job = flink(f"/jobs/{job_id}")
        if job["state"] == "RUNNING" and all(step["status"] == "RUNNING" for step in job["vertices"]):
            return job
        if job["state"] in ("FAILED", "CANCELED", "FINISHED"):
            raise RuntimeError(f"The job is {job['state']}: {flink(f'/jobs/{job_id}/exceptions')}")
        time.sleep(0.5)
    raise TimeoutError(f"Job {job_id} is not running yet. See {FLINK}")


def wait_until_read(manifest, count):
    """Wait until Flink itself has read the first `count` events and saved that, and return its position.

    Flink reports its position after a finished checkpoint. Kafka's own end of the topic would prove nothing.
    """
    position, problem = TopicPartition(manifest["source_topic"], 0), None
    consumer = Consumer({"bootstrap.servers": KAFKA, "group.id": f"shopil_{manifest['run_id']}", "enable.auto.commit": False})
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                [position] = consumer.committed([position], timeout=5)
                if position.offset >= count:
                    return position.offset
            except KafkaException as error:  # A new broker may still be choosing who answers this.
                problem = error
            time.sleep(0.5)
        raise TimeoutError(f"Flink has not read {count} events. Last position: {position.offset}. {problem or ''}")
    finally:
        consumer.close()


def stop(job_id):
    deadline = time.monotonic() + 60
    while (state := flink(f"/jobs/{job_id}")["state"]) not in ("FAILED", "CANCELED", "FINISHED"):
        if time.monotonic() > deadline:
            raise TimeoutError(f"Job {job_id} is still {state}, so its topics were not deleted")
        flink(f"/jobs/{job_id}?mode=cancel", "PATCH")
        time.sleep(0.5)


def flink(path, method="GET"):
    with requests.Session() as http:
        http.trust_env = False
        response = http.request(method, FLINK + path, timeout=15)
    response.raise_for_status()
    return response.json()


def save(path, value):
    """Write the whole file or nothing, so that a reader never sees half of it."""
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def now():
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
