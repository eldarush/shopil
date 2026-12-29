import pytest
from conftest import create_table, read_sink, run_files

EVENTS = "minute_events.jsonl"


@pytest.fixture(scope="module")
def results(flink):
    create_table(flink, "sink_metrics_1m.sql", "sink_topic")
    run_files(flink, "03_metrics_1m.sql", "11_insert_metrics_1m.sql")
    return read_sink(flink, 4)


def test_every_product_gets_its_six_metrics_for_each_minute(results):
    metrics = {}
    for row in results:
        minute, product = row["window_start"][11:16], row["product_id"]
        average, percent = (value if value is None else round(value, 2) for value in list(row.values())[8:])
        metrics[minute, product] = (*list(row.values())[4:8], average, percent)
    assert len(results) == 4
    assert metrics == {
        # The repeated order counts once, three reviews do not multiply it, and the amount on a review is ignored.
        ("10:00", 1): (2, 110, 3, 1, 2.67, 33.33),
        # A free order counts. The rating on an order is ignored, so there is no average.
        ("10:00", 2): (1, 0, 0, 0, None, None),
        ("10:00", 3): (0, 0, 1, 0, 5, 0),
        # 10:00:59.999 belongs to the first minute and 10:01:00.000 to the second.
        ("10:01", 1): (1, 1, 0, 0, None, None),
    }


def test_results_follow_the_shared_interface(results):
    for row in results:
        assert list(row) == [
            "window_start", "window_end", "window_size_seconds", "product_id", "order_count", "order_amount_cents",
            "review_count", "negative_review_count", "avg_rating", "negative_review_pct",
        ]
        assert row["window_size_seconds"] == 60
    bounds = {(row["window_start"], row["window_end"]) for row in results}
    assert bounds == {("2026-01-15 10:00:00", "2026-01-15 10:01:00"), ("2026-01-15 10:01:00", "2026-01-15 10:02:00")}
