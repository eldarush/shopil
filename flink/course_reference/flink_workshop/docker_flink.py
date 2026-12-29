"""Helpers for the Hebrew Flink Docker lesson.

Python sends SQL through the real Apache Flink SQL Gateway and JSON through Kafka.
It never computes the actual window aggregation in place of Flink.
All resources have a per-run name, and cleanup is limited to those resources.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parent
PROJECT = "flink-lesson"
PHASES = ["A", "B", "LATE", "C"]
RESULT_COLUMNS = ["window_start", "window_end", "wiki", "edits"]


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temp.replace(path)


def load_events() -> list[dict[str, Any]]:
    """Validate the shared file; only four business fields go to Kafka."""
    with (ROOT / "input" / "events.csv").open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    seen: set[str] = set()
    for row in rows:
        if row["bot"].lower() not in {"true", "false"}:
            raise ValueError("bot חייב להיות true או false בקובץ המקור")
        row["bot"] = row["bot"].lower() == "true"
        row["send_order"] = int(row["send_order"])
        datetime.strptime(row["event_time"], "%Y-%m-%d %H:%M:%S.%f")
        if row["phase"] not in PHASES or row["event_id"] in seen:
            raise ValueError("phase לא מוכר או event_id כפול בקובץ המקור")
        seen.add(row["event_id"])
    return sorted(rows, key=lambda row: row["send_order"])


def compose(*arguments: str) -> None:
    """Run only this Compose project, from the directory containing this helper."""
    if shutil.which("docker") is None:
        raise RuntimeError("Docker אינו מותקן או אינו ב-PATH. התקינו Docker Desktop והפעילו Linux containers.")
    command = ["docker", "compose", "--project-name", PROJECT, "--file", str(ROOT / "docker-compose.yml"), *arguments]
    print(" ".join(command), flush=True)
    # No shell: works with Windows paths and does not interpolate credentials.
    result = subprocess.run(command, cwd=ROOT, check=False)
    if result.returncode:
        raise RuntimeError("פקודת Docker נכשלה. בדקו את ההודעה מעל ואת הפעולה של Docker Desktop.")


def start_stack() -> None:
    """Start the lesson stack without changing another Docker project."""
    compose("up", "--build", "--detach")


def stop_stack() -> None:
    """Stop this project's containers; keep its data volume for an intentional resume."""
    compose("stop")


class DockerLab:
    def __init__(self, state: dict[str, Any], directory: Path):
        self.state = state
        self.directory = directory
        self.gateway = state["gateway_url"].rstrip("/")
        self.flink_rest = state["flink_rest_url"].rstrip("/")
        self.bootstrap = state["bootstrap_servers"]
        self.internal_bootstrap = state["internal_bootstrap_servers"]
        self.http = requests.Session()
        # These endpoints are local. A corporate HTTP_PROXY must not capture them.
        self.http.trust_env = False

    @classmethod
    def open(cls) -> "DockerLab":
        """Resume the active manifest; a cleaned run creates a new isolated namespace."""
        output = ROOT / "Output" / "docker"
        active = output / "active_run.json"
        if active.exists():
            pointer = json.loads(active.read_text(encoding="utf-8"))
            directory = output / pointer["run_id"]
            state = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
            if not state.get("cleaned"):
                print("ממשיכים את הריצה השמורה:", state["run_id"])
                return cls(state, directory)
        run_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + uuid.uuid4().hex[:6]
        directory = output / run_id
        state = {
            "run_id": run_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "gateway_url": os.environ.get("FLINK_LESSON_GATEWAY", "http://127.0.0.1:18083/v1"),
            "flink_rest_url": os.environ.get("FLINK_LESSON_REST", "http://127.0.0.1:18081"),
            "bootstrap_servers": os.environ.get("FLINK_LESSON_BOOTSTRAP", "127.0.0.1:29094"),
            "internal_bootstrap_servers": os.environ.get("FLINK_LESSON_INTERNAL_BOOTSTRAP", "kafka:19092"),
            "source_topic": f"flink_lesson_{run_id}_events",
            "sink_topic": f"flink_lesson_{run_id}_windows",
            "phases": {},
            "operations": [],
            "input_sha256": hashlib.sha256((ROOT / "input" / "events.csv").read_bytes()).hexdigest(),
            "cleaned": False,
        }
        lab = cls(state, directory)
        lab.save()
        _write_json(active, {"run_id": run_id})
        print("נוצרה ריצה:", run_id)
        return lab

    def save(self) -> None:
        _write_json(self.directory / "manifest.json", self.state)

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        url = path if path.startswith("http") else self.gateway + path
        response = self.http.request(method, url, timeout=30, **kwargs)
        if not response.ok:
            raise RuntimeError(f"Flink SQL Gateway: HTTP {response.status_code}\n{response.text[:5000]}")
        return response.json() if response.content else {}

    def ready(self, timeout: float = 120) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        last_error = "השירותים עדיין עולים"
        while time.monotonic() < deadline:
            try:
                gateway = self._request("GET", "/info")
                response = self.http.get(self.flink_rest + "/overview", timeout=5)
                response.raise_for_status()
                flink = response.json()
                if flink.get("slots-total", 0) < 1:
                    raise RuntimeError("TaskManager עדיין לא נרשם")
                kafka = AdminClient({"bootstrap.servers": self.bootstrap, "log_level": 0}).list_topics(timeout=5)
                result = {"gateway": gateway, "flink_version": flink.get("flink-version"),
                          "taskmanagers": flink.get("taskmanagers"), "slots": flink.get("slots-total"),
                          "kafka_brokers": len(kafka.brokers)}
                _write_json(self.directory / "readiness.json", result)
                return result
            except Exception as exc:
                last_error = str(exc)
                time.sleep(2)
        raise TimeoutError("השירותים לא מוכנים. הפעילו compose('logs', '--tail', '60').\n" + last_error)

    def connect(self) -> str:
        if self.state.get("session"):
            self._request("GET", "/sessions/" + self.state["session"])
            return self.state["session"]
        response = self._request("POST", "/sessions", json={
            "sessionName": "lesson_" + self.state["run_id"],
            "properties": {
                "execution.runtime-mode": "STREAMING",
                "execution.target": "remote",
                "table.local-time-zone": "UTC",
                "parallelism.default": "1",
                "table.exec.resource.default-parallelism": "1",
                "pipeline.auto-watermark-interval": "200ms",
                "execution.checkpointing.interval": "5s",
                "pipeline.name": "lesson_" + self.state["run_id"],
            },
        })
        self.state["session"] = response["sessionHandle"]
        self.save()
        return self.state["session"]

    def create_topics(self) -> list[str]:
        topics = [self.state["source_topic"], self.state["sink_topic"]]
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        existing = admin.list_topics(timeout=15).topics
        fresh = [NewTopic(t, num_partitions=1, replication_factor=1) for t in topics if t not in existing]
        for name, future in admin.create_topics(fresh).items() if fresh else []:
            future.result(timeout=30)
            print("נוצר topic:", name)
        meta = admin.list_topics(timeout=15)
        for topic in topics:
            if len(meta.topics[topic].partitions) != 1:
                raise RuntimeError("בתרגיל נדרשת partition אחת בלבד: " + topic)
        self.state["topics_created"] = True
        self.save()
        return topics

    def sql(self) -> dict[str, str]:
        source = f"""CREATE TEMPORARY TABLE IF NOT EXISTS lesson_events (
  event_id STRING,
  wiki STRING,
  bot BOOLEAN,
  event_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '{self.state['source_topic']}',
  'properties.bootstrap.servers' = '{self.internal_bootstrap}',
  'properties.group.id' = 'flink_lesson_{self.state['run_id']}',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'json.fail-on-missing-field' = 'true',
  'json.ignore-parse-errors' = 'false'
)"""
        sink = f"""CREATE TEMPORARY TABLE IF NOT EXISTS lesson_windows (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  wiki STRING,
  edits BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = '{self.state['sink_topic']}',
  'properties.bootstrap.servers' = '{self.internal_bootstrap}',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'sink.delivery-guarantee' = 'at-least-once'
)"""
        insert = """INSERT INTO lesson_windows
SELECT window_start, window_end, wiki, COUNT(*) AS edits
FROM TABLE(
  TUMBLE(TABLE lesson_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
WHERE bot = FALSE
GROUP BY window_start, window_end, wiki"""
        return {"source": source, "sink": sink, "insert": insert}

    def execute(self, sql: str, label: str, timeout: float = 90) -> dict[str, Any]:
        session = self.state.get("session") or self.connect()
        base = f"/sessions/{session}"
        op = self._request("POST", base + "/statements", json={"statement": sql})["operationHandle"]
        self.state["operations"].append({"label": label, "handle": op})
        self.save()
        (self.directory / f"{len(self.state['operations']):02d}_{label}.sql").write_text(sql + ";\n", encoding="utf-8")
        deadline = time.monotonic() + timeout
        path = base + f"/operations/{op}/result/0?rowFormat=JSON"
        while time.monotonic() < deadline:
            status = self._request("GET", base + f"/operations/{op}/status")["status"]
            if status in {"ERROR", "CANCELED", "CLOSED"}:
                # The result endpoint includes the server-side exception for ERROR.
                detail = self._request("GET", path)
                raise RuntimeError(f"פעולת SQL הסתיימה במצב {status}: {detail}")
            if status in {"FINISHED", "RUNNING"}:
                data = self._request("GET", path)
                if data.get("resultType") != "NOT_READY":
                    _write_json(self.directory / f"{len(self.state['operations']):02d}_{label}_response.json", data)
                    return data
            time.sleep(0.3)
        raise TimeoutError("SQL לא החזיר תשובה בזמן. הפעולה נשמרה ב-manifest ואפשר לבדוק את הלוגים.")

    def create_tables(self) -> None:
        statements = self.sql()
        self.execute(statements["source"], "source_ddl")
        self.execute(statements["sink"], "sink_ddl")
        self.state["tables_created"] = True
        self.save()

    def start_job(self) -> str:
        if self.state.get("job_id"):
            print("המשימה כבר נוצרה:", self.state["job_id"])
            self.wait_running()
            return self.state["job_id"]
        if not self.state.get("tables_created"):
            raise RuntimeError("צרו קודם את שתי טבלאות Flink.")
        if any(op["label"] == "window_job" for op in self.state["operations"]):
            raise RuntimeError("כבר נשלחה בקשת INSERT אך אין Job ID שמור. בדקו Dashboard ולוגים לפני פתיחת משימה נוספת.")
        response = self.execute(self.sql()["insert"], "window_job")
        job_id = response.get("jobID")
        if not job_id:
            for row in response.get("results", {}).get("data", []):
                for field in row.get("fields", []):
                    if isinstance(field, str) and re.fullmatch(r"[0-9a-fA-F]{32}", field):
                        job_id = field
                        break
        if not job_id:
            raise RuntimeError("Flink לא החזיר Job ID. בדקו את קובץ התשובה ב-Output לפני שליחה נוספת.")
        self.state["job_id"] = job_id
        self.save()
        self.wait_running()
        return job_id

    def wait_running(self, timeout: float = 90) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            response = self.http.get(self.flink_rest + "/jobs/" + self.state["job_id"], timeout=10)
            response.raise_for_status()
            job = response.json()
            if job["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in job.get("vertices", [])):
                return {"job_id": job["jid"], "state": job["state"], "vertices": len(job.get("vertices", []))}
            if job["state"] in {"FAILED", "CANCELED", "FINISHED", "SUSPENDED"}:
                error = self.http.get(self.flink_rest + "/jobs/" + self.state["job_id"] + "/exceptions", timeout=10)
                raise RuntimeError("משימת Flink אינה רצה: " + error.text[:6000])
            time.sleep(1)
        raise TimeoutError("משימת Flink עדיין לא RUNNING. בדקו את Flink Dashboard ואת לוגי TaskManager.")

    def send_phase(self, phase: str) -> list[dict[str, Any]]:
        if phase not in PHASES:
            raise ValueError("phase חייב להיות A, B, LATE או C")
        current_hash = hashlib.sha256((ROOT / "input" / "events.csv").read_bytes()).hexdigest()
        if current_hash != self.state["input_sha256"]:
            raise RuntimeError("קובץ המקור השתנה בתוך ריצה. סיימו ונקו את הריצה לפני שינוי הנתונים.")
        if phase in self.state["phases"]:
            raise RuntimeError("השלב כבר נשלח או התחיל להישלח. לא שולחים שוב כדי למנוע ספירה כפולה; בדקו manifest או פתחו ריצה חדשה לאחר ניקוי.")
        previous = PHASES[:PHASES.index(phase)]
        if not all(self.state["phases"].get(p, {}).get("status") == "sent" for p in previous):
            raise RuntimeError("יש לבצע את שלבי השליחה לפי הסדר: A, B, LATE, C")
        if phase == "LATE" and not self.state.get("first_window_verified"):
            raise RuntimeError("לפני האירוע המאוחר חייבים לאמת שהחלון הראשון כבר נסגר והתקבל ב-Kafka.")
        self.wait_running()
        rows = [r for r in load_events() if r["phase"] == phase]
        self.state["phases"][phase] = {"status": "sending", "event_ids": [r["event_id"] for r in rows]}
        self.save()
        deliveries: list[dict[str, Any]] = []
        errors: list[str] = []
        producer = Producer({"bootstrap.servers": self.bootstrap, "enable.idempotence": True,
                             "acks": "all", "client.id": "lesson_" + self.state["run_id"]})
        def delivered(error: Any, message: Any) -> None:
            if error:
                errors.append(str(error))
            else:
                deliveries.append({"partition": message.partition(), "offset": message.offset()})
        for row in rows:
            value = {key: row[key] for key in ["event_id", "wiki", "bot", "event_time"]}
            # Kafka record timestamp remains the current send time. The historical
            # business event_time lives in JSON and drives Flink's watermark.
            # Copying historical event_time into Kafka metadata can expire records
            # under topic retention while this lesson is still running.
            producer.produce(self.state["source_topic"], partition=0,
                             key=row["event_id"].encode(), value=json.dumps(value).encode(),
                             on_delivery=delivered)
            producer.poll(0)
        remaining = producer.flush(30)
        if remaining or errors:
            self.state["phases"][phase]["status"] = "uncertain"
            self.state["phases"][phase]["errors"] = errors
            self.save()
            raise RuntimeError("אישור שליחה חלקי. לא מריצים שוב תא זה; נקו והתחילו ריצה חדשה. " + str(errors))
        self.state["phases"][phase].update(status="sent", deliveries=deliveries)
        self.save()
        _write_json(self.directory / f"phase_{phase}_sent.json", rows)
        print(f"נשלחו {len(rows)} אירועים בשלב {phase}; התקבלו אישורי Kafka.")
        return rows

    def _snapshot(self, topic: str, timeout: float = 10) -> list[dict[str, Any]]:
        """Read a bounded snapshot up to current high watermark, not an endless consumer."""
        consumer = Consumer({"bootstrap.servers": self.bootstrap,
                             "group.id": "lesson_snapshot_" + uuid.uuid4().hex,
                             "enable.auto.commit": False, "auto.offset.reset": "earliest",
                             "isolation.level": "read_committed"})
        try:
            partition = TopicPartition(topic, 0)
            low, high = consumer.get_watermark_offsets(partition, timeout=timeout)
            if high <= low:
                return []
            consumer.assign([TopicPartition(topic, 0, low)])
            rows: list[dict[str, Any]] = []
            deadline = time.monotonic() + timeout
            next_offset = low
            while next_offset < high and time.monotonic() < deadline:
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        break
                    raise RuntimeError(str(message.error()))
                next_offset = message.offset() + 1
                if message.value() is not None:
                    rows.append(json.loads(message.value()))
            if next_offset < high:
                raise TimeoutError("צילום המצב של Kafka לא הושלם בזמן.")
            return rows
        finally:
            consumer.close()

    def results(self, min_rows: int = 0, timeout: float = 45) -> list[dict[str, Any]]:
        deadline = time.monotonic() + timeout
        while True:
            rows = self._snapshot(self.state["sink_topic"])
            rows = normalize_results(rows)
            if len(rows) >= min_rows:
                _write_json(self.directory / "actual_windows.json", rows)
                return rows
            if time.monotonic() >= deadline:
                self.wait_running(timeout=5)
                raise TimeoutError(f"התקבלו {len(rows)} שורות מתוך {min_rows}. בדקו שהשלב המקדם watermark נשלח.")
            time.sleep(0.5)

    def source_snapshot(self) -> list[dict[str, Any]]:
        return self._snapshot(self.state["source_topic"])

    def wait_source_checkpoint(self, expected_events: int, timeout: float = 60) -> int:
        """Observe the source offset committed by a completed Flink checkpoint."""
        consumer = Consumer({"bootstrap.servers": self.bootstrap,
                             "group.id": "flink_lesson_" + self.state["run_id"],
                             "enable.auto.commit": False})
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                try:
                    partitions = consumer.committed([TopicPartition(self.state["source_topic"], 0)], timeout=5)
                except KafkaException as exc:
                    # A new single-node broker may still be electing the group coordinator.
                    transient = {getattr(KafkaError, name, None) for name in [
                        "NOT_COORDINATOR", "COORDINATOR_LOAD_IN_PROGRESS", "COORDINATOR_NOT_AVAILABLE",
                        "_WAIT_COORD", "_TIMED_OUT", "_TRANSPORT",
                    ]}
                    if exc.args and hasattr(exc.args[0], "code") and exc.args[0].code() in transient:
                        time.sleep(0.5)
                        continue
                    raise
                if partitions[0].offset >= expected_events:
                    return partitions[0].offset
                time.sleep(0.5)
            raise TimeoutError("Flink עדיין לא אישר checkpoint שמכיל את כל האירועים. בדקו Dashboard לפני הסקת מסקנות על הפלט.")
        finally:
            consumer.close()

    def verify_first_window(self) -> list[dict[str, Any]]:
        actual = self.results(min_rows=2)
        expected = json.loads((ROOT / "input" / "expected_windows.json").read_text(encoding="utf-8"))[:2]
        if actual != normalize_results(expected):
            raise AssertionError(f"החלון הראשון אינו תואם. actual={actual}")
        self.state["first_window_verified"] = True
        self.save()
        return actual

    def verify_final(self) -> list[dict[str, Any]]:
        actual = self.results(min_rows=4)
        expected = json.loads((ROOT / "input" / "expected_windows.json").read_text(encoding="utf-8"))
        if actual != normalize_results(expected):
            raise AssertionError(f"התוצאות אינן תואמות; ייתכנו שליחה כפולה או סדר שלבים שגוי. actual={actual}")
        self.state["verified"] = True
        self.save()
        return actual

    def runtime_metrics(self) -> list[dict[str, Any]]:
        """Keep the metric names returned by this actual runtime, not assumed names."""
        if not self.state.get("job_id"):
            return []
        job_url = self.flink_rest + "/jobs/" + self.state["job_id"]
        job = self.http.get(job_url, timeout=10).json()
        output = []
        for vertex in job.get("vertices", []):
            url = job_url + "/vertices/" + vertex["id"] + "/metrics"
            available = self.http.get(url, timeout=10).json()
            names = [m["id"] for m in available if any(s in m["id"].lower() for s in ["watermark", "laterecord", "numrecordsin", "numrecordsout"])]
            if names:
                values = self.http.get(url, params={"get": ",".join(names)}, timeout=10).json()
                output.extend({"operator": vertex["name"], **value} for value in values)
        _write_json(self.directory / "runtime_metrics.json", output)
        return output

    def cleanup(self) -> dict[str, Any]:
        """Cancel only our job; close our session and delete only our two topics."""
        if self.state.get("cleaned"):
            return {"already_cleaned": True, "run_id": self.state["run_id"]}
        if self.state.get("job_id"):
            job_url = self.flink_rest + "/jobs/" + self.state["job_id"]
            check = self.http.get(job_url, timeout=10)
            if not check.ok and check.status_code != 404:
                check.raise_for_status()
            if check.ok and check.json().get("state") not in {"FINISHED", "FAILED", "CANCELED"}:
                response = self.http.patch(job_url, params={"mode": "cancel"}, timeout=15)
                response.raise_for_status()
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    status = self.http.get(job_url, timeout=10).json().get("state")
                    if status in {"FINISHED", "FAILED", "CANCELED"}:
                        break
                    time.sleep(0.5)
                else:
                    raise TimeoutError("המשימה עדיין נעצרת; לא מוחקים את topics עד העצירה.")
        if self.state.get("session"):
            response = self.http.delete(self.gateway + "/sessions/" + self.state["session"], timeout=15)
            missing_session = response.status_code in {400, 500} and "session" in response.text.lower() and any(
                phrase in response.text.lower() for phrase in ["does not exist", "not found", "cannot find"]
            )
            if response.status_code not in {200, 404} and not missing_session:
                response.raise_for_status()
        topics = [self.state["source_topic"], self.state["sink_topic"]]
        prefix = "flink_lesson_" + self.state["run_id"] + "_"
        if any(not t.startswith(prefix) for t in topics):
            raise RuntimeError("שם topic אינו שייך לריצה; הניקוי נעצר.")
        admin = AdminClient({"bootstrap.servers": self.bootstrap})
        existing = admin.list_topics(timeout=10).topics
        owned = [t for t in topics if t in existing]
        if owned:
            for _, future in admin.delete_topics(owned, operation_timeout=15).items():
                future.result(timeout=20)
        self.state["cleaned"] = True
        self.save()
        return {"run_id": self.state["run_id"], "removed_topics": owned, "job_cancelled": self.state.get("job_id"),
                "evidence_preserved": str(self.directory)}


def normalize_results(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    cleaned = []
    for row in rows:
        out = {key: row[key] for key in RESULT_COLUMNS}
        for key in ["window_start", "window_end"]:
            value = datetime.fromisoformat(str(out[key]).replace("Z", "+00:00"))
            out[key] = value.strftime("%Y-%m-%d %H:%M:%S.") + f"{value.microsecond // 1000:03d}"
        out["edits"] = int(out["edits"])
        cleaned.append(out)
    return sorted(cleaned, key=lambda r: (r["window_start"], r["wiki"]))
