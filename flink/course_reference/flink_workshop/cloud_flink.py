"""Small, bounded Confluent Cloud Flink SQL v1 client for the Hebrew workshop.

No cloud calls are made on import. Secrets never enter the ownership journal.
The notebook executes one explicit stage at a time; it does not execute PyFlink.
Official contract: https://docs.confluent.io/cloud/current/flink/operate-and-deploy/flink-rest-api.html
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from getpass import getpass
from pathlib import Path
from urllib.parse import parse_qs, quote, urljoin, urlsplit

import pandas as pd
import requests


class CloudLabError(RuntimeError):
    """A student-facing error that contains no authentication material."""


class CloudHTTPError(CloudLabError):
    def __init__(self, status_code: int, message: str):
        self.status_code = status_code
        super().__init__(message)


def _placeholder(value: str) -> bool:
    return not value or value.upper().startswith(("YOUR_", "REPLACE_")) or value.startswith("<")


def _read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if path.exists():
        for number, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                raise CloudLabError(f"cloud.env: שורה {number} חייבת להיות NAME=value.")
            name, value = line.split("=", 1)
            name, value = name.strip(), value.strip()
            if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name):
                raise CloudLabError(f"cloud.env: שם משתנה לא תקין בשורה {number}.")
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            values[name] = value
    return values


@dataclass(frozen=True)
class CloudConfig:
    organization_id: str
    environment_id: str
    provider: str
    region: str
    catalog: str
    database: str
    compute_pool_id: str
    api_key: str = field(repr=False)
    api_secret: str = field(repr=False)
    cloud_api_key: str = field(default="", repr=False)
    cloud_api_secret: str = field(default="", repr=False)

    @classmethod
    def load(cls, path: str | Path = "cloud.env", prompt_secrets: bool = True) -> "CloudConfig":
        file_values = _read_env(Path(path))
        keys = {
            "organization_id": "FLINK_ORG_ID", "environment_id": "FLINK_ENV_ID",
            "provider": "FLINK_CLOUD_PROVIDER", "region": "FLINK_CLOUD_REGION",
            "catalog": "FLINK_CATALOG", "database": "FLINK_DATABASE",
            "compute_pool_id": "FLINK_COMPUTE_POOL_ID", "api_key": "FLINK_API_KEY",
            "api_secret": "FLINK_API_SECRET", "cloud_api_key": "CLOUD_API_KEY",
            "cloud_api_secret": "CLOUD_API_SECRET",
        }
        data = {name: os.environ.get(key, file_values.get(key, "")).strip() for name, key in keys.items()}
        data = {name: "" if _placeholder(value) else value for name, value in data.items()}
        public_fields = [name for name in keys if name not in {"api_key", "api_secret", "cloud_api_key", "cloud_api_secret"}]
        missing = [keys[name] for name in public_fields if not data[name]]
        if missing:
            raise CloudLabError("יש להשלים ב-cloud.env: " + ", ".join(missing))
        if prompt_secrets:
            for name in ("api_key", "api_secret"):
                if not data[name]:
                    data[name] = getpass(keys[name] + " (hidden): ").strip()
        missing_secrets = [keys[name] for name in ("api_key", "api_secret") if not data[name]]
        if missing_secrets:
            raise CloudLabError("חסרים פרטי הזדהות של Flink: " + ", ".join(missing_secrets))
        config = cls(**data)
        config.validate()
        return config

    def validate(self) -> None:
        try:
            uuid.UUID(self.organization_id)
        except ValueError:
            raise CloudLabError("FLINK_ORG_ID חייב להיות מזהה הארגון בפורמט UUID.") from None
        if not re.fullmatch(r"env-[a-zA-Z0-9]+", self.environment_id):
            raise CloudLabError("FLINK_ENV_ID צריך להתחיל ב-env-.")
        if self.provider not in {"aws", "gcp", "azure"}:
            raise CloudLabError("FLINK_CLOUD_PROVIDER צריך להיות aws, gcp או azure באותיות קטנות.")
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", self.region):
            raise CloudLabError("FLINK_CLOUD_REGION אינו בפורמט תקין.")
        if not re.fullmatch(r"(?:lfcp|fcp)-[a-zA-Z0-9]+", self.compute_pool_id):
            raise CloudLabError("יש להגדיר מזהה Compute Pool קיים, בדרך כלל lfcp-...")
        if any("\n" in value or "\r" in value for value in (self.catalog, self.database)):
            raise CloudLabError("שם Catalog/Database אינו תקין.")
        if bool(self.cloud_api_key) != bool(self.cloud_api_secret):
            raise CloudLabError("לגילוי Compute Pools יש לספק גם CLOUD_API_KEY וגם CLOUD_API_SECRET, או להשאיר את שניהם ריקים.")

    @property
    def endpoint(self) -> str:
        return f"https://flink.{self.region}.{self.provider}.confluent.cloud"

    @property
    def base_path(self) -> str:
        return f"/sql/v1/organizations/{self.organization_id}/environments/{self.environment_id}/statements"

    def public(self) -> dict[str, str]:
        return {key: str(getattr(self, key)) for key in (
            "organization_id", "environment_id", "provider", "region", "catalog", "database", "compute_pool_id"
        )}


class FlinkCloudClient:
    def __init__(self, config: CloudConfig):
        self.config = config
        self.session = requests.Session()
        self.session.auth = (config.api_key, config.api_secret)
        self.session.headers.update({"Accept": "application/json", "User-Agent": "flink-hebrew-workshop/1.0"})

    def _redact(self, text: str) -> str:
        for secret in (self.config.api_key, self.config.api_secret, self.config.cloud_api_key, self.config.cloud_api_secret):
            if secret:
                text = text.replace(secret, "[REDACTED]")
        return text[:1200]

    def _url(self, path_or_url: str) -> str:
        url = urljoin(self.config.endpoint, path_or_url)
        parsed = urlsplit(url)
        expected = urlsplit(self.config.endpoint)
        if parsed.scheme != "https" or parsed.netloc != expected.netloc or parsed.username or parsed.password:
            raise CloudLabError("נחסמה כתובת תוצאות שאינה בשרת Flink שהוגדר.")
        if parsed.path != self.config.base_path and not parsed.path.startswith(self.config.base_path + "/"):
            raise CloudLabError("נחסמה כתובת תוצאות מחוץ לארגון/סביבה של המחברת.")
        return url

    def _request(self, method: str, path_or_url: str, *, body=None, params=None, content_type=None) -> dict:
        url = self._url(path_or_url)
        headers = {"Content-Type": content_type or "application/json"} if body is not None else {}
        try:
            response = self.session.request(method, url, json=body, params=params, headers=headers,
                                            timeout=(8, 20), allow_redirects=False)
        except requests.RequestException as exc:
            raise CloudLabError(f"תקשורת הענן נעצרה ({type(exc).__name__}). לא נוצר ניסיון שליחה חוזר אוטומטי; הריצו שוב את אותו תא כדי לבדוק את אותו Statement.") from None
        if response.status_code >= 300:
            try:
                data = response.json()
                detail = "; ".join(str(e.get("detail") or e.get("title") or e.get("code", "")) for e in data.get("errors", []))
                if not detail:
                    detail = str(data.get("message") or data.get("detail") or "")
            except (ValueError, AttributeError, TypeError):
                detail = ""
            hints = {
                401: "בדקו Flink API key ו-secret של האזור; מפתח Kafka אינו תחליף.",
                403: "בדקו הרשאות Flink, Compute Pool, נושאי Kafka ו-Schema Registry של בעל המפתח.",
                404: "בדקו Organization, Environment, Region ושם Statement.",
                409: "שם המשאב כבר קיים או שהגרסה השתנתה; לא ייווצר שם חלופי אוטומטית.",
                429: "מגבלת קצב: המתינו לזמן Retry-After ונסו שוב את אותו תא.",
            }
            message = f"HTTP {response.status_code}. {hints.get(response.status_code, '')} {self._redact(detail)}"
            raise CloudHTTPError(response.status_code, message.strip())
        if response.status_code == 204 or not response.content:
            return {}
        try:
            return response.json()
        except ValueError:
            raise CloudLabError("שרת Flink החזיר תשובה שאינה JSON תקין.") from None

    def statement_path(self, name: str) -> str:
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,99}", name):
            raise CloudLabError("שם Statement אינו תקין.")
        return self.config.base_path + "/" + quote(name, safe="")

    def get(self, name: str) -> dict:
        return self._request("GET", self.statement_path(name))

    def check_connection(self) -> dict:
        try:
            self._request("GET", self.config.base_path,
                          params={"page_size": 1, "spec.compute_pool_id": self.config.compute_pool_id})
        except CloudHTTPError as exc:
            if exc.status_code != 403:
                raise
            return {"authentication": "READ_PROBE_DENIED (HTTP 403)", "api": "sql/v1",
                    "endpoint": self.config.endpoint, "environment": self.config.environment_id,
                    "note": "הרשאת הרשימה לא אומתה. בהרשאה מוגבלת ל-Compute Pool אפשר להמשיך לניסיון SQL במאגר שהוגדר; כל פעולה תיבדק בשרת. 403 אינו מוצג כהצלחת חיבור."}
        return {"authentication": "OK", "api": "sql/v1", "endpoint": self.config.endpoint,
                "environment": self.config.environment_id, "note": "בדיקת הרשאה לקריאה בלבד; עדיין לא הורצה שאילתת SQL."}

    def pool_statement_names(self, max_pages: int = 5) -> tuple[set[str], bool]:
        """Read a bounded, pool-filtered listing for deletion reconciliation.

        Pool-scoped RBAC can hide nonexistent statements behind HTTP 403.
        A 403 alone is never interpreted as evidence of successful deletion.
        """
        names: set[str] = set()
        params = {"page_size": 100, "spec.compute_pool_id": self.config.compute_pool_id}
        seen_tokens: set[str] = set()
        for _ in range(max_pages):
            page = self._request("GET", self.config.base_path, params=params)
            names.update(row["name"] for row in page.get("data", []) if row.get("name"))
            next_url = page.get("metadata", {}).get("next")
            if not next_url:
                return names, True
            parsed = urlsplit(self._url(next_url))
            if parsed.path != self.config.base_path:
                raise CloudLabError("קישור רשימת ה-Statements חרג מהנתיב המורשה.")
            tokens = parse_qs(parsed.query).get("page_token", [])
            if len(tokens) != 1 or tokens[0] in seen_tokens:
                raise CloudLabError("רשימת ה-Statements החזירה Cursor לא תקין.")
            seen_tokens.add(tokens[0])
            params["page_token"] = tokens[0]
        return names, False

    def create(self, name: str, sql: str, properties: dict | None = None) -> dict:
        props = {"sql.current-catalog": self.config.catalog, "sql.current-database": self.config.database}
        props.update(properties or {})
        body = {"name": name, "spec": {"statement": sql, "compute_pool_id": self.config.compute_pool_id,
                                      "properties": props}}
        return self._request("POST", self.config.base_path, body=body)

    def stop(self, name: str) -> dict:
        # The official guide uses JSON Patch with lowercase RFC 6902 op names.
        return self._request("PATCH", self.statement_path(name),
                             body=[{"path": "/spec/stopped", "op": "replace", "value": True}],
                             content_type="application/json-patch+json")

    def delete(self, name: str) -> dict:
        return self._request("DELETE", self.statement_path(name))

    def results(self, name: str, next_url: str | None = None) -> dict:
        path = next_url or self.statement_path(name) + "/results"
        url = self._url(path)
        if urlsplit(url).path != self.statement_path(name) + "/results":
            raise CloudLabError("קישור העמוד הבא אינו שייך לתוצאות ה-Statement המבוקש.")
        return self._request("GET", url)

    def discover_compute_pools(self) -> list[dict]:
        """Optional read-only discovery, using a separate Cloud management key."""
        cfg = self.config
        if not cfg.cloud_api_key or not cfg.cloud_api_secret:
            raise CloudLabError("הגילוי האופציונלי דורש Cloud management API key; אפשר להעתיק את מזהה ה-Compute Pool מהמסוף ולדלג.")
        try:
            response = requests.get("https://api.confluent.cloud/fcpm/v2/compute-pools",
                                    params={"environment": cfg.environment_id, "page_size": 100},
                                    auth=(cfg.cloud_api_key, cfg.cloud_api_secret), timeout=(8, 20), allow_redirects=False)
        except requests.RequestException as exc:
            raise CloudLabError(f"גילוי Compute Pools נכשל ({type(exc).__name__}).") from None
        if response.status_code != 200:
            raise CloudHTTPError(response.status_code, f"גילוי Compute Pools: HTTP {response.status_code}; בדקו Cloud management API key והרשאות קריאה.")
        data = response.json()
        rows = []
        for pool in data.get("data", []):
            spec = pool.get("spec", {})
            rows.append({"id": pool.get("id"), "name": spec.get("display_name"),
                         "cloud": spec.get("cloud"), "region": spec.get("region"),
                         "phase": pool.get("status", {}).get("phase"),
                         "selected": pool.get("id") == cfg.compute_pool_id})
        if data.get("metadata", {}).get("next"):
            print("מוצג העמוד הראשון בלבד (עד 100 Compute Pools).")
        return rows


def sql_identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def sql_string(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def timestamp_text(value) -> str:
    value = pd.Timestamp(value)
    if value.tzinfo is not None:
        value = value.tz_convert("UTC").tz_localize(None)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def load_events(path: str | Path) -> pd.DataFrame:
    frame = pd.read_csv(path, dtype={"event_id": str, "wiki": str, "bot": str})
    required = {"send_order", "phase", "event_id", "wiki", "bot", "event_time"}
    if not required.issubset(frame.columns) or frame["event_id"].duplicated().any():
        raise CloudLabError("קובץ input/events.csv אינו תואם את חוזה הנתונים או מכיל event_id כפול.")
    boolean_text = frame["bot"].str.lower()
    if not boolean_text.isin(["true", "false"]).all():
        raise CloudLabError("עמודת bot צריכה להכיל true או false בלבד.")
    frame["bot"] = boolean_text.eq("true")
    frame["event_time"] = pd.to_datetime(frame["event_time"], utc=True)
    return frame.sort_values("send_order").reset_index(drop=True)


class CloudWorkshop:
    """One persisted session. Every mutating action has one stable Statement name.

    Re-running a notebook cell retrieves its previous Statement instead of
    sending the INSERT again. A new session requires explicitly archiving the
    local journal after cloud cleanup. Do not edit the journal by hand.
    """
    def __init__(self, client: FlinkCloudClient, output_dir: str | Path, input_file: str | Path):
        self.client = client
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.path = self.output_dir / "session.json"
        self.input_file = Path(input_file)
        self.events = load_events(self.input_file)
        fingerprint = hashlib.sha256(self.input_file.read_bytes()).hexdigest()
        if self.path.exists():
            self.state = json.loads(self.path.read_text(encoding="utf-8"))
            if self.state["configuration"] != client.config.public() or self.state["input_sha256"] != fingerprint:
                raise CloudLabError("קיים יומן ריצה עבור סביבה או קלט אחרים. השתמשו בתיקיית Output חדשה; אין למחוק יומן של ריצה פעילה.")
        else:
            run_id = datetime.now(timezone.utc).strftime("%y%m%d%H%M%S") + uuid.uuid4().hex[:8]
            self.state = {"format": 1, "run_id": run_id, "table": "flink_lab_" + run_id,
                          "configuration": client.config.public(), "input_sha256": fingerprint,
                          "created_at": datetime.now(timezone.utc).isoformat(), "actions": {},
                          "first_window_verified": False, "table_created": False, "table_dropped": False}
            self._save()

    def _save(self) -> None:
        temp = self.path.with_suffix(".tmp")
        temp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2), encoding="utf-8")
        temp.replace(self.path)

    @property
    def table(self) -> str:
        return self.state["table"]

    @property
    def qualified_table(self) -> str:
        cfg = self.client.config
        return ".".join(sql_identifier(s) for s in (cfg.catalog, cfg.database, self.table))

    def _action(self, key: str) -> dict:
        if key not in self.state["actions"]:
            raise CloudLabError(f"השלב {key} טרם נשלח. הריצו קודם את תא השלב.")
        return self.state["actions"][key]

    def _check_owned(self, key: str, resource: dict) -> dict:
        action = self._action(key)
        if resource.get("name") != action["name"] or resource.get("spec", {}).get("statement") != action["sql"]:
            raise CloudLabError("פרטי ה-Statement אינם תואמים את יומן הבעלות; הפעולה נעצרה.")
        uid = resource.get("metadata", {}).get("uid")
        if action.get("uid") and uid != action["uid"]:
            raise CloudLabError("מזהה ה-Statement השתנה מאז הריצה; לא נעצור או נמחק משאב חלופי.")
        if uid:
            action["uid"] = uid
        action["phase"] = resource.get("status", {}).get("phase", "UNKNOWN")
        self._save()
        return resource

    def submit(self, key: str, sql: str, properties: dict | None = None) -> dict:
        if self.state.get("table_dropped"):
            raise CloudLabError("הריצה כבר נוקתה. יש לפתוח ריצה חדשה בתיקיית Output אחרת.")
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,25}", key):
            raise CloudLabError("מפתח שלב לא תקין.")
        digest = hashlib.sha256((sql + json.dumps(properties or {}, sort_keys=True)).encode()).hexdigest()
        if key not in self.state["actions"]:
            self.state["actions"][key] = {"name": f"flinklab-{self.state['run_id']}-{key}", "sql": sql,
                                          "digest": digest, "phase": "PLANNED", "rows": [], "pages": [],
                                          "cursor": None, "deleted": False}
            self._save()  # Persist stable name before POST; interrupted requests cannot duplicate INSERTs.
        action = self._action(key)
        if action["digest"] != digest:
            raise CloudLabError("אותו שלב כבר נרשם עם SQL אחר. אין לשנות SQL באמצע ריצה.")
        if action.get("deleted"):
            raise CloudLabError("Statement זה כבר נמחק בשלב הניקוי.")
        if action.get("uid"):
            try:
                resource = self.client.get(action["name"])
            except CloudHTTPError as exc:
                if exc.status_code != 404:
                    raise
                raise CloudLabError("Statement שכבר נוצר אינו נמצא עוד. הוא לא יישלח שוב כדי למנוע כפילות קלט.") from None
        else:
            # POST the journaled stable name first: pool-scoped permissions may
            # return 403, rather than 404, for a GET of a nonexistent Statement.
            # A manual retry after an ambiguous response returns 409, then GET
            # reconciles the already-created resource without duplicate input.
            try:
                resource = self.client.create(action["name"], sql, properties)
            except CloudHTTPError as create_exc:
                if create_exc.status_code != 409:
                    raise
                resource = self.client.get(action["name"])
        return self._check_owned(key, resource)

    def status(self, key: str) -> dict:
        action = self._action(key)
        resource = self._check_owned(key, self.client.get(action["name"]))
        phase = resource.get("status", {}).get("phase", "UNKNOWN")
        detail = self.client._redact(resource.get("status", {}).get("detail", ""))
        if phase in {"FAILING", "FAILED"}:
            raise CloudLabError(f"השלב {key} נכשל ({phase}): {detail}")
        return resource

    def wait(self, key: str, desired=("COMPLETED",), seconds: float = 40) -> dict:
        deadline = time.monotonic() + min(max(seconds, 0), 50)
        previous = None
        while True:
            resource = self.status(key)
            phase = resource["status"]["phase"]
            if phase != previous:
                print(f"{key}: {phase}")
                previous = phase
            if phase in desired:
                if key == "create-table" and phase == "COMPLETED":
                    self.state["table_created"] = True
                    self._save()
                return resource
            if phase in {"STOPPED", "DELETING"}:
                raise CloudLabError(f"השלב {key} נמצא במצב {phase}; הוא לא הושלם כמצופה.")
            if time.monotonic() >= deadline:
                print("חלון ההמתנה הסתיים. הריצו שוב את תא ההמתנה לאותו שלב; אין לשלוח INSERT חדש.")
                return resource
            time.sleep(min(3, max(0, deadline - time.monotonic())))

    def require_completed(self, key: str) -> None:
        phase = self.status(key).get("status", {}).get("phase")
        if phase != "COMPLETED":
            raise CloudLabError(f"השלב {key} עדיין במצב {phase}. הריצו lab.wait('{key}') לפני ההמשך.")
        if key == "create-table":
            self.state["table_created"] = True
            self._save()

    def create_table_sql(self) -> str:
        return f"""CREATE TABLE {self.qualified_table} (
    event_id STRING,
    wiki STRING,
    bot BOOLEAN,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'scan.startup.mode' = 'earliest-offset');"""

    def window_sql(self) -> str:
        return f"""SELECT window_start, window_end, wiki, COUNT(*) AS edits
FROM TUMBLE(TABLE {self.qualified_table}, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
WHERE bot = FALSE
GROUP BY window_start, window_end, wiki;"""

    def start_window_query(self) -> dict:
        self.require_completed("create-table")
        return self.submit("windows", self.window_sql(), {"sql.tables.scan.idle-timeout": "0"})

    def insert_sql(self, event_ids: list[str]) -> str:
        chosen = self.events[self.events["event_id"].isin(event_ids)]
        if len(chosen) != len(event_ids) or len(set(event_ids)) != len(event_ids):
            raise CloudLabError("מזהי האירועים אינם תואמים לקובץ הקלט.")
        values = []
        for row in chosen.itertuples(index=False):
            values.append(f"({sql_string(row.event_id)}, {sql_string(row.wiki)}, {'TRUE' if row.bot else 'FALSE'}, TIMESTAMP {sql_string(timestamp_text(row.event_time))})")
        return f"INSERT INTO {self.qualified_table} (event_id, wiki, bot, event_time) VALUES\n" + ",\n".join(values) + ";"

    def send(self, key: str, event_ids: list[str], requires: str | None = None) -> dict:
        self.require_completed("create-table")
        if requires:
            self.require_completed(requires)
        query_phase = self.status("windows").get("status", {}).get("phase")
        if query_phase != "RUNNING":
            raise CloudLabError(f"שאילתת החלונות צריכה להיות RUNNING; כרגע {query_phase}.")
        if "e08" in event_ids and not self.state.get("first_window_verified"):
            raise CloudLabError("אין לשלוח e08 לפני שנצפו ואומתו שתי תוצאות החלון הראשון.")
        return self.submit(key, self.insert_sql(event_ids))

    def poll_results(self, key: str, minimum_rows: int = 1, seconds: float = 40) -> pd.DataFrame:
        deadline = time.monotonic() + min(max(seconds, 0), 50)
        while True:
            action = self._action(key)
            resource = self.status(key)
            phase = resource.get("status", {}).get("phase")
            schema = resource.get("status", {}).get("traits", {}).get("schema", {}).get("columns", [])
            if schema:
                action["columns"] = [column["name"] for column in schema]
            if phase in {"RUNNING", "COMPLETED", "STOPPED"}:
                page = self.client.results(action["name"], action.get("cursor"))
                rows = page.get("results", {}).get("data", [])
                signature = hashlib.sha256(json.dumps([action.get("cursor"), rows], sort_keys=True).encode()).hexdigest()
                if rows and signature not in action["pages"]:
                    action["rows"].extend(rows)
                    action["pages"].append(signature)
                next_url = page.get("metadata", {}).get("next")
                if next_url:
                    self.client._url(next_url)  # Validate before persisting a follow-up URL.
                    action["cursor"] = next_url
                self._save()
                if len(action["rows"]) >= minimum_rows:
                    return self.result_frame(key)
                if phase == "COMPLETED" and not next_url:
                    return self.result_frame(key)
            if time.monotonic() >= deadline:
                print(f"נאספו {len(action['rows'])} שורות. חלון ההמתנה הסתיים; הריצו שוב את תא הקריאה כדי להמשיך מאותו Cursor.")
                return self.result_frame(key)
            time.sleep(min(3, max(0, deadline - time.monotonic())))

    def result_frame(self, key: str = "windows") -> pd.DataFrame:
        action = self._action(key)
        rows = action["rows"]
        if key == "windows":
            columns = ["window_start", "window_end", "wiki", "edits"]
        else:
            columns = action.get("columns", [])
        values = [entry.get("row", []) for entry in rows]
        if values and (not columns or len(columns) != len(values[0])):
            columns = [f"column_{i + 1}" for i in range(len(values[0]))]
        result = pd.DataFrame(values, columns=columns)
        if key == "windows" and not result.empty:
            if any(int(entry.get("op", 0)) != 0 for entry in rows):
                raise CloudLabError("התוצאה מכילה עדכון/מחיקה בלתי צפויים. התרגיל מצפה לפלט סופי מסוג INSERT בלבד.")
            for col in ("window_start", "window_end"):
                result[col] = result[col].map(timestamp_text)
            result["edits"] = pd.to_numeric(result["edits"], errors="raise").astype(int)
            result = result.sort_values(["window_start", "wiki"]).reset_index(drop=True)
        return result

    def verify(self, expected: list[dict], first_window: bool = False) -> pd.DataFrame:
        actual = self.result_frame()
        target = pd.DataFrame(expected)[["window_start", "window_end", "wiki", "edits"]].copy()
        for col in ("window_start", "window_end"):
            target[col] = target[col].map(timestamp_text)
        if first_window:
            start = target["window_start"].min()
            target = target[target["window_start"].eq(start)]
            actual = actual[actual["window_start"].eq(start)]
        sort = ["window_start", "wiki"]
        target = target.sort_values(sort).reset_index(drop=True)
        actual = actual.sort_values(sort).reset_index(drop=True)
        if actual.to_dict("records") != target.to_dict("records"):
            raise CloudLabError("האימות עדיין לא עבר: חסרות תוצאות או שהן שונות מהצפוי. הציגו את actual ואת expected, המתינו באמצעות poll_results, ואל תתקדמו לשלב LATE לפני אימות החלון הראשון.")
        if first_window:
            self.state["first_window_verified"] = True
            self._save()
        actual.to_csv(self.output_dir / ("first_window_verified.csv" if first_window else "verified_windows.csv"), index=False, encoding="utf-8-sig")
        print("האימות עבר מול הנתונים הצפויים בקובץ input/expected_windows.json.")
        return actual

    def ownership_frame(self) -> pd.DataFrame:
        return pd.DataFrame([{"stage": key, "statement": value["name"], "phase": value.get("phase"),
                              "deleted": value.get("deleted", False)} for key, value in self.state["actions"].items()])

    def stop_owned(self) -> pd.DataFrame:
        """Request STOP only for journal-owned statements, never any account-wide list."""
        for key, action in list(self.state["actions"].items()):
            if action.get("deleted"):
                continue
            try:
                resource = self._check_owned(key, self.client.get(action["name"]))
            except CloudHTTPError as exc:
                if exc.status_code == 404:
                    continue
                raise
            phase = resource.get("status", {}).get("phase")
            if phase not in {"COMPLETED", "STOPPED", "FAILED", "DELETING"}:
                self.client.stop(action["name"])
                action["phase"] = "STOP_REQUESTED"
                self._save()
        return self.ownership_frame()

    def drop_owned_table(self) -> dict:
        """Explicit cleanup cell only. Refuses when table ownership was not proved."""
        if not self.state.get("table_created"):
            raise CloudLabError("אין רישום של CREATE TABLE שהושלם בהצלחה; לא תתבצע מחיקת טבלה.")
        if self.state.get("table_dropped"):
            return {"status": "already_dropped"}
        for key, action in self.state["actions"].items():
            if key == "drop-table" or action.get("deleted"):
                continue
            try:
                resource = self._check_owned(key, self.client.get(action["name"]))
            except CloudHTTPError as exc:
                if exc.status_code == 404:
                    continue
                raise
            if resource.get("status", {}).get("phase") not in {"COMPLETED", "STOPPED", "FAILED"}:
                raise CloudLabError("יש Statement שטרם נעצר. הריצו שוב stop_owned, המתינו, ורק אז מחקו את טבלת התרגול.")
        return self.submit("drop-table", f"DROP TABLE {self.qualified_table};")

    def finish_cleanup(self) -> pd.DataFrame:
        if self.state.get("table_dropped") and all(a.get("deleted") for a in self.state["actions"].values()):
            return self.ownership_frame()
        if not self.state.get("table_dropped"):
            self.require_completed("drop-table")
            self.state["table_dropped"] = True
            self._save()
        pool_listing = None
        for key, action in list(self.state["actions"].items()):
            if action.get("deleted"):
                continue
            try:
                resource = self._check_owned(key, self.client.get(action["name"]))
                phase = resource.get("status", {}).get("phase")
                if phase == "DELETING":
                    continue
                if phase not in {"COMPLETED", "STOPPED", "FAILED"}:
                    raise CloudLabError("ניקוי נעצר: נותר Statement פעיל בריצה.")
                if not action.get("delete_requested"):
                    self.client.delete(action["name"])
                    action["delete_requested"] = True
                    action["phase"] = "DELETE_REQUESTED"
                    self._save()
                # DELETE returns 202, so only a subsequent 404 confirms removal.
                self._check_owned(key, self.client.get(action["name"]))
            except CloudHTTPError as exc:
                if exc.status_code == 403 and action.get("delete_requested"):
                    # Confirm absence through a successful complete scoped list;
                    # do not mistake a general permission error for a deletion.
                    if pool_listing is None:
                        try:
                            pool_listing = self.client.pool_statement_names()
                        except CloudHTTPError as listing_error:
                            if listing_error.status_code != 403:
                                raise
                            pool_listing = (set(), False)
                    names, complete = pool_listing
                    if not complete or action["name"] in names:
                        action["phase"] = "DELETE_ACCEPTED_UNVERIFIED"
                        self._save()
                        continue
                    action["deletion_verified_by"] = "successful_complete_pool_listing_after_delete"
                elif exc.status_code != 404:
                    raise
                action["deleted"] = True
                action["phase"] = "DELETED"
                self._save()
        if not all(a.get("deleted") for a in self.state["actions"].values()):
            print("בקשות המחיקה נשלחו, אך חלקן עדיין בתהליך. הריצו שוב את תא סיום הניקוי כדי לאמת היעלמות מהשרת.")
        return self.ownership_frame()
