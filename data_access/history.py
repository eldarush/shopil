"""Map stream product IDs to their Assignment 1 history."""

from hashlib import sha256
import json
from pathlib import Path

import duckdb

HISTORY_TABLES = ("marts.mart_product_reviews", "marts.fct_orders", "staging.stg_reviews")


def read_product_history(database: Path, product_ids: list[int]) -> list[dict]:
    """Return one historical row per requested product, or fail."""
    with duckdb.connect(str(database), read_only=True) as connection:
       
        result = connection.execute("""
            SELECT product_id, product_name,category,review_count, avg_rating,
                   negative_reviews, paid_orders, revenue
            FROM marts.mart_product_reviews
            WHERE list_contains(?, product_id)
            ORDER BY product_id
        """, [product_ids])
        columns = [column[0] for column in result.description]
        rows = [dict(zip(columns, row)) for row in result.fetchall()]

        found = [row["product_id"] for row in rows]
    if found!= sorted(product_ids):
        raise ValueError(f"Expected products {product_ids}, found {found}")
    return [{**row, "revenue": str(row["revenue"])} for row in rows]


def read_history_manifest(database: Path) -> dict:
    """Describe which UTC dates [start, end) history covers and fingerprint its rows."""
    with duckdb.connect(str(database), read_only=True) as connection:
        # Review times are stored with a time zone; without this the text depends on the computer.
        connection.execute("SET TimeZone = 'UTC'")
        connection.begin()
        orders = connection.execute("""
            SELECT CAST(min(order_date) AS VARCHAR), CAST(max(order_date) + 1 AS VARCHAR)
            FROM marts.fct_orders WHERE status = 'paid'
        """).fetchone()
        reviews = connection.execute("""
            SELECT CAST(CAST(min(created_at) AS DATE) AS VARCHAR),
                   CAST(CAST(max(created_at) AS DATE) + 1 AS VARCHAR)
            FROM staging.stg_reviews
        """).fetchone()
        # Hash rows, not the file: rebuilding the same data can change the file's bytes.
        contents = {
            table: connection.execute(
                f"SELECT CAST(COLUMNS(*) AS VARCHAR) FROM {table} ORDER BY ALL").fetchall()
            for table in HISTORY_TABLES
        }
    digest = sha256(json.dumps(contents, ensure_ascii=False).encode("utf-8")).hexdigest()
    return {
        "history_version": f"sha256:{digest}",
        "paid_orders": {"start": orders[0], "end": orders[1]},
        "reviews": {"start": reviews[0], "end": reviews[1]},
    }
