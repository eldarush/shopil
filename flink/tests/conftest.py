"""Run SQL on the workshop's real Flink. Without it these tests are skipped, but in CI they fail."""

import os
import time
import uuid
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests
from confluent_kafka import Producer
from shopil_flink import gateway_contract as contract
from shopil_flink import job
from shopil_flink.gateway import Gateway

FIXTURES = Path(__file__).parent / "fixtures"


def send(topic, values):
    producer = Producer({"bootstrap.servers": job.KAFKA, "acks": "all", "enable.idempotence": True})
    for value in values:
        producer.produce(topic, value=value, partition=0)
    assert producer.flush(30) == 0


def create_events(lab):
    """The real source table, but it stops at the end of the topic, so every query finishes."""
    table = contract.source_table(lab.source_topic, job.KAFKA_INSIDE_DOCKER, lab.source_topic)
    # The clock moves after every event, so a late event is late in every run.
    lab.gateway.query(table.replace("WITH (", """WITH (
  'scan.bounded.mode' = 'latest-offset',
  'scan.watermark.emit.strategy' = 'on-event',"""))
    run_files(lab, "01_valid_events.sql", "02_unique_events.sql")


def create_sink(lab, result):
    """All sinks of a test share one topic."""
    lab.gateway.query(contract.sink_table(result, lab.sink_topic, job.KAFKA_INSIDE_DOCKER))


def run_files(lab, *names):
    for name in names:
        lab.gateway.query((contract.SQL / name).read_text(encoding="utf-8"))


def read_sink(lab, count, timeout=40):
    """Wait for this many results in Kafka, then return everything that is there."""
    deadline = time.monotonic() + timeout
    while len(messages := job.read_topic(lab.sink_topic)) < count and time.monotonic() < deadline:
        time.sleep(0.5)
    return [message["value"] for message in messages]


@pytest.fixture(scope="session")
def running():
    try:
        requests.get(job.GATEWAY, timeout=2)
    except requests.ConnectionError:
        # A skipped test looks green, so in CI a missing Flink must be an error.
        (pytest.fail if os.environ.get("CI") else pytest.skip)("Flink is not running. See flink/README.md")


@pytest.fixture(scope="module")
def lab(running, tmp_path_factory):
    """A Flink session with two empty Kafka topics."""
    name = f"test_{uuid.uuid4().hex[:8]}"
    topics = [f"{name}_events", f"{name}_results"]
    with closing(Gateway(job.GATEWAY, name)) as gateway:
        job.create_topics(topics, record=tmp_path_factory.mktemp("lab") / "topics.json")
        yield SimpleNamespace(gateway=gateway, source_topic=topics[0], sink_topic=topics[1])
    job.delete_topics(topics)


@pytest.fixture(scope="module")
def flink(request, lab):
    """A session that holds the events in the test module's EVENTS file."""
    send(lab.source_topic, (FIXTURES / request.module.EVENTS).read_bytes().splitlines())
    create_events(lab)
    return lab
