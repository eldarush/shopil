"""Immutable per-question bytes and two scoped CrewAI tools."""

import json
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from typing import Literal

from crewai.tools import BaseTool
from pydantic import PrivateAttr

from .models import Product, Record, Text

Family = Literal[
    "metrics_1m",
    "metrics_5m",
    "alerts_1m",
    "top2_1m",
    "availability",
    "reconciliation",
    "source_evidence",
]


class EvidenceQuery(Record):
    snapshot_id: Text
    result_type: Family | None = None
    product_id: Product | None = None
    evidence_ids: list[Text] | None = None


class HistoryQuery(Record):
    snapshot_id: Text
    product_ids: list[Product]


def utc(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None or result.utcoffset().total_seconds() != 0:
        raise ValueError("UTC timestamp required")
    return result


def facts(data):
    for section in ("rows", "availability", "source_evidence", "products"):
        for row in data[section]:
            yield row["result_type"] if section == "rows" else section, row
    if data["reconciliation"] is not None:
        yield "reconciliation", data["reconciliation"]


@dataclass(frozen=True)
class Snapshot:
    raw: bytes

    def __post_init__(self):
        d = self.data
        if d["schema_version"] != 1 or utc(d["start"]) >= utc(d["end"]):
            raise ValueError("invalid version or interval")
        utc(d["captured_at"])
        for field in ("question", "history_version", "snapshot_id", "run_id"):
            if not isinstance(d[field], str) or not d[field].strip():
                raise ValueError(field)
        if not isinstance(d["offsets"], list):
            raise TypeError("offsets must be a list")
        ids = set()
        for _, row in facts(d):
            key = row["evidence_id"]
            if (
                not isinstance(key, str)
                or not key.strip()
                or key in ids
                or not row["source"]
                or not row["units"]
            ):
                raise ValueError(f"bad or duplicate evidence {key}")
            if row.get("run_id", d["run_id"]) != d["run_id"]:
                raise ValueError("mixed run")
            ids.add(key)
        for row in d["rows"]:
            width = {
                "metrics_1m": 60,
                "alerts_1m": 60,
                "top2_1m": 60,
                "metrics_5m": 300,
            }[row["result_type"]]
            if (
                utc(row["window_end"]) - utc(row["window_start"])
            ).total_seconds() != width or row.get("status", "final") != "final":
                raise ValueError("invalid final window")
            if type(row["order_amount_cents"]) is not int:
                raise TypeError("integer agorot required")

    @property
    def data(self):
        return json.loads(self.raw)

    @property
    def digest(self):
        return sha256(self.raw).hexdigest()


class ReadTool(BaseTool):
    _read: object = PrivateAttr()

    def _run(self, **kwargs):
        return self._read(**kwargs)


def bind(snapshot, role, attempt, receipts):

    def build(name, schema, history):
        def read(**kwargs):
            data = snapshot.data
            if len(receipts) >= 4:
                raise RuntimeError("tool call limit")
            q = schema.model_validate(kwargs)
            if q.snapshot_id != data["snapshot_id"]:
                raise ValueError("foreign snapshot")
            rows = []
            for family, row in facts(data):
                if history != (family == "products"):
                    continue
                product = row.get("product_id")
                if history:
                    if product not in q.product_ids:
                        continue
                else:
                    if q.result_type and q.result_type != family:
                        continue
                    if q.product_id and product != q.product_id:
                        continue
                    if (
                        q.evidence_ids is not None
                        and row["evidence_id"] not in q.evidence_ids
                    ):
                        continue
                rows.append({"family": family, **row})
            ids = [row["evidence_id"] for row in rows]
            if not history and q.evidence_ids and set(ids) != set(q.evidence_ids):
                raise ValueError("unknown or out-of-scope evidence")
            receipts.append(
                {
                    "run_id": data["run_id"],
                    "agent": role,
                    "task": role,
                    "attempt": attempt,
                    "snapshot_id": q.snapshot_id,
                    "digest": snapshot.digest,
                    "tool": name,
                    "parameters": q.model_dump(),
                    "returned_ids": ids,
                }
            )
            return {
                "snapshot_id": q.snapshot_id,
                "start": data["start"],
                "end": data["end"],
                "records": rows,
                "state": "observed" if rows else "no_matching_record",
            }

        tool = ReadTool(
            name=name,
            args_schema=schema,
            description="Read historical mart and clean reviews."
            if history
            else "Read final windows, availability, SQL and Kafka evidence.",
        )
        tool._read = read
        return tool

    return [
        build("read_evidence", EvidenceQuery, False),
        build("read_product_context", HistoryQuery, True),
    ]
