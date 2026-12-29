"""Run SQL on the workshop's real Flink. These tests are skipped when it is not running."""

import time
from pathlib import Path

import docker_flink
import pytest
import requests
from confluent_kafka import Producer

SQL = Path(__file__).parents[1] / "sql"
FIXTURES = Path(__file__).parent / "fixtures"


def open_lab(directory):
    """Create a run whose files stay outside the pinned workshop folder."""
    (directory / "input").mkdir()
    (directory / "input" / "events.csv").touch()
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(docker_flink, "ROOT", directory)
        lab = docker_flink.DockerLab.open()
    lab.ready()
    for _ in range(20):
        try:
            lab.create_topics()
            return lab
        except KeyError:  # A new topic can be missing from the broker's list for a moment.
            time.sleep(0.5)
    raise TimeoutError("Kafka does not list the new topics")


def send(lab, values):
    producer = Producer({"bootstrap.servers": lab.bootstrap, "acks": "all", "enable.idempotence": True})
    for value in values:
        producer.produce(lab.state["source_topic"], value=value, partition=0)
    assert producer.flush(30) == 0


def query(lab, sql, timeout=60):
    """Return every row of one statement. `op` says whether Flink added, changed or removed it."""
    base = f"/sessions/{lab.connect()}"
    operation = lab._request("POST", base + "/statements", json={"statement": sql})["operationHandle"]
    page = f"{base}/operations/{operation}/result/0?rowFormat=JSON"
    rows = []
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = lab._request("GET", page)
        if data["resultType"] == "NOT_READY":
            time.sleep(0.2)
            continue
        names = [column["name"] for column in data["results"]["columns"]]
        rows += [{"op": row["kind"], **dict(zip(names, row["fields"]))} for row in data["results"]["data"]]
        if data["resultType"] == "EOS":
            return rows
        page = lab.gateway.removesuffix("/v1") + data["nextResultUri"]
    raise TimeoutError(sql)


def create_table(lab, fixture, topic, **values):
    ddl = (FIXTURES / fixture).read_text(encoding="utf-8")
    query(lab, ddl.format(topic=lab.state[topic], bootstrap=lab.internal_bootstrap, **values))


def create_sink(lab, name, extra=""):
    """All test sinks share one topic. `extra` holds the columns after the six metrics."""
    create_table(lab, "sink.sql", "sink_topic", name=name, extra=extra)


def run_files(lab, *names):
    for name in names:
        query(lab, (SQL / name).read_text(encoding="utf-8"))


def create_events(lab):
    create_table(lab, "shopil_events.sql", "source_topic")
    run_files(lab, "01_valid_events.sql", "02_unique_events.sql")


def read_sink(lab, count, timeout=40):
    """Wait for this many results in Kafka, then return everything that is there."""
    deadline = time.monotonic() + timeout
    while len(rows := lab._snapshot(lab.state["sink_topic"])) < count and time.monotonic() < deadline:
        time.sleep(0.5)
    return rows


@pytest.fixture(scope="module")
def lab(tmp_path_factory):
    """A new run with empty Kafka topics."""
    try:
        requests.get("http://127.0.0.1:18083/v1/info", timeout=2)
    except requests.ConnectionError:
        pytest.skip("Flink is not running. See flink/README.md")
    lab = open_lab(tmp_path_factory.mktemp("flink"))
    try:
        yield lab
    finally:
        lab.cleanup()


@pytest.fixture(scope="module")
def flink(request, lab):
    """A run that holds the events in the test module's EVENTS file."""
    send(lab, (FIXTURES / request.module.EVENTS).read_bytes().splitlines())
    create_events(lab)
    return lab
