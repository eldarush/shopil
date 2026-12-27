import duckdb
import pytest

from data_access.history import read_history_manifest, read_product_history


@pytest.fixture
def mart(tmp_path):
    """A small private mart: 5 is valid, 6 appears twice, 7 does not exist."""
    path = tmp_path / "mart.duckdb"
    with duckdb.connect(str(path)) as connection:
        connection.execute("CREATE SCHEMA marts")
        connection.execute("""
            CREATE TABLE marts.mart_product_reviews AS
            SELECT * FROM (VALUES
                (5, 'charger', 'electronics', 2, 3.5, 1, 4, 100.10::DECIMAL(10, 2)),
                (6, 'mug', 'home', 1, 4.0, 0, 1, 20.00::DECIMAL(10, 2)),
                (6, 'other mug', 'home', 1, 4.0, 0, 1, 20.00::DECIMAL(10, 2))
            ) AS t(product_id, product_name, category, review_count, avg_rating,
                   negative_reviews, paid_orders, revenue)
        """)
        connection.execute("""
            CREATE TABLE marts.fct_orders AS
            SELECT * FROM (VALUES
                (1, 'paid', DATE '2025-01-02'),
                (2, 'paid', DATE '2025-01-05'),
                (3, 'cancelled', DATE '2025-01-09')
            ) AS t(order_id, status, order_date)
        """)
        connection.execute("CREATE SCHEMA staging")
        connection.execute("""
            CREATE TABLE staging.stg_reviews AS
            SELECT 1 AS review_id, 4 AS rating, TIMESTAMPTZ '2025-01-03 23:30:00+00' AS created_at
        """)
    return path


def test_product_resolves_to_its_history(mart):
    assert read_product_history(mart, [5]) == [{
        "product_id": 5, "product_name": "charger", "category": "electronics",
        "review_count": 2, "avg_rating": 3.5, "negative_reviews": 1,
        "paid_orders": 4, "revenue": "100.10",
    }]


def test_missing_product_is_rejected(mart):
    with pytest.raises(ValueError):
        read_product_history(mart, [5, 7])


def test_duplicate_product_is_rejected(mart):
    with pytest.raises(ValueError):
        read_product_history(mart, [5, 6])


def test_manifest_reports_covered_dates(mart):
    manifest = read_history_manifest(mart)
    assert manifest["paid_orders"] == {"start": "2025-01-02", "end": "2025-01-06"}
    assert manifest["reviews"] == {"start": "2025-01-03", "end": "2025-01-04"}


@pytest.mark.parametrize("change", [
    "UPDATE marts.mart_product_reviews SET paid_orders = 5 WHERE product_id = 5",
    "UPDATE marts.fct_orders SET status = 'paid' WHERE order_id = 3",
    "UPDATE staging.stg_reviews SET rating = 5",
])
def test_fingerprint_changes_only_when_history_changes(mart, change):
    before = read_history_manifest(mart)["history_version"]
    assert read_history_manifest(mart)["history_version"] == before
    with duckdb.connect(str(mart)) as connection:
        connection.execute(change)
    assert read_history_manifest(mart)["history_version"] != before
