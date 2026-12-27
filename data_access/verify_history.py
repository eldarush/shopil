"""Save SHOPIL-62 evidence: compare history with the submitted Assignment 1 batch evidence."""

import argparse
from datetime import UTC, datetime
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory

import duckdb

from . import history

STREAM_PRODUCTS = [5, 6, 7, 8]
MART = "marts.mart_product_reviews"


def rejection(database: Path, change: str) -> str:
    """Change a disposable copy of the warehouse and return the resulting error."""
    with TemporaryDirectory() as directory:
        copy = Path(directory) / "warehouse.duckdb"
        shutil.copyfile(database, copy)
        with duckdb.connect(str(copy)) as connection:
            connection.execute(change)
        try:
            history.read_product_history(copy, STREAM_PRODUCTS)
        except ValueError as error:
            return f"ValueError: {error}"
    return "accepted"


def verify(warehouse: Path, batch_evidence: Path, output: Path) -> bool:
    evidence = json.loads(batch_evidence.read_text(encoding="utf-8"))["first"]
    products = evidence["product_metrics"]
    before = history.read_history_manifest(warehouse)
    mapping = history.read_product_history(warehouse, STREAM_PRODUCTS)
    with duckdb.connect(str(warehouse), read_only=True) as connection:
        ids = [row[0] for row in connection.execute(
            f"SELECT product_id FROM {MART} ORDER BY product_id").fetchall()]
        paid = connection.execute(
            "SELECT count(*), sum(amount) FROM marts.fct_orders WHERE status = 'paid'").fetchone()
        reviews = [row[0] for row in connection.execute(
            "SELECT review_id FROM staging.stg_reviews ORDER BY review_id").fetchall()]
    missing = rejection(warehouse, f"DELETE FROM {MART} WHERE product_id = 7")
    duplicate = rejection(
        warehouse, f"INSERT INTO {MART} SELECT * FROM {MART} WHERE product_id = 6")

    comparisons = {
        "product_ids": ([p["product_id"] for p in products], ids),
        "stream_product_mapping": (
            [{**p, "revenue": str(p["revenue"])} for p in products
             if p["product_id"] in STREAM_PRODUCTS], mapping),
        "paid_orders": (sum(p["paid_orders"] for p in products), paid[0]),
        "paid_revenue_ils": (str(sum(Decimal(p["revenue"]) for p in products)), str(paid[1])),
        "clean_review_ids": (evidence["retained_review_ids"], reviews),
        "missing_product_7": ("ValueError: Expected products [5, 6, 7, 8], found [5, 6, 8]", missing),
        "duplicate_product_6": (
            "ValueError: Expected products [5, 6, 7, 8], found [5, 6, 6, 7, 8]", duplicate),
        "history_version_after_checks": (
            before["history_version"], history.read_history_manifest(warehouse)["history_version"]),
    }
    checks = {name: {"expected": expected, "actual": actual, "passed": expected == actual}
              for name, (expected, actual) in comparisons.items()}
    passed = all(check["passed"] for check in checks.values())
    report = {
        "ticket": "SHOPIL-62",
        "created_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "command": "uv run --project data_access --locked python -m data_access.verify_history"
                   " --warehouse WAREHOUSE --batch-evidence A1_COMPARISON_JSON --output OUTPUT",
        "inputs": {"warehouse": warehouse.name, "history_version": before["history_version"],
                   "batch_evidence": batch_evidence.name,
                   "batch_evidence_sha256": sha256(batch_evidence.read_bytes()).hexdigest()},
        "limitations": [
            "The missing and duplicate checks are simulations on disposable warehouse copies.",
            "No live Kafka or Flink run is involved, so constancy between S1 and S2 is not proven here.",
        ],
        "checks": checks,
        "passed": passed,
    }
    output.mkdir(parents=True)  # An existing evidence directory is never overwritten.
    for name, value in (("history-manifest", before), ("product-mapping", mapping), ("checks", report)):
        (output / f"{name}.json").write_text(
            json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    # The exact SQL that produced the results.
    shutil.copyfile(history.__file__, output / "history.py")
    for name, check in checks.items():
        print("PASS" if check["passed"] else "FAIL", name)
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", type=Path, required=True)
    parser.add_argument("--batch-evidence", type=Path, required=True,
                        help="Assignment 1 evidence/batch/comparison.json")
    parser.add_argument("--output", type=Path, required=True, help="New directory, such as Output/RUN_ID")
    args = parser.parse_args()
    sys.exit(0 if verify(args.warehouse, args.batch_evidence, args.output) else 1)


if __name__ == "__main__":
    main()
