import pytest
from conftest import create_sink, read_sink, run_files

EVENTS = "ranking_events.jsonl"
METRICS = [
    "window_start", "window_end", "window_size_seconds", "product_id", "order_count", "order_amount_cents",
    "review_count", "negative_review_count", "avg_rating", "negative_review_pct",
]


@pytest.fixture(scope="module")
def results(flink):
    create_sink(flink, "sink_top2_1m", ", `rank` BIGINT")
    create_sink(flink, "sink_alerts_1m", ", alert_type STRING, negative_review_threshold INT")
    run_files(flink, "03_metrics_1m.sql", "13_insert_top2_1m.sql", "14_insert_alerts_1m.sql")
    return read_sink(flink, 5)


def test_at_most_two_sellers_are_ranked_in_each_minute(results):
    ranked = [row for row in results if "rank" in row]
    assert sorted((row["window_start"][11:16], row["rank"], row["product_id"]) for row in ranked) == [
        # 2 and 3 tie, so the lower ID wins although 3 sold first. Product 1 sold less.
        ("10:00", 1, 2),
        ("10:00", 2, 3),
        # The only seller gets no invented partner. A free order is still a sale.
        ("10:01", 1, 1),
        # 10:02 has only a review, so nobody is ranked.
    ]
    assert all(list(row) == [*METRICS, "rank"] for row in ranked)


def test_three_negative_reviews_in_one_minute_raise_one_alert(results):
    alerts = [row for row in results if "alert_type" in row]
    # Product 4 has two in 10:00 and one in 10:02. Only a full five minutes would reach three.
    assert sorted((row["window_start"][11:16], row["product_id"], row["negative_review_count"], row["review_count"])
                  for row in alerts) == [("10:00", 5, 3, 3), ("10:00", 6, 4, 5)]
    for row in alerts:
        assert list(row) == [*METRICS, "alert_type", "negative_review_threshold"]
        assert (row["alert_type"], row["negative_review_threshold"]) == ("negative_reviews", 3)
