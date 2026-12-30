EVENTS = "counterexamples.jsonl"


def test_only_events_that_pass_the_business_rules_are_valid(flink):
    rows = flink.gateway.query("SELECT event_id FROM valid_events")
    assert [row["event_id"] for row in rows] == [
        "order", "order", "order-zero", "review-1", "review-5", "review-resent",
    ]


def test_the_first_valid_copy_to_arrive_is_kept(flink):
    rows = flink.gateway.query("SELECT event_id, amount_cents, rating FROM unique_events")
    assert [tuple(row.values()) for row in rows] == [
        # The second copy of "order" has an earlier event_time and another amount.
        ("INSERT", "order", 100, None),
        ("INSERT", "order-zero", 0, None),
        ("INSERT", "review-1", None, 1),
        ("INSERT", "review-5", None, 5),
        # The first copy of "review-resent" was invalid.
        ("INSERT", "review-resent", None, 4),
    ]


def test_unique_events_are_append_only_and_work_in_event_time_windows(flink):
    columns = {row["name"]: row["type"] for row in flink.gateway.query("DESCRIBE unique_events")}
    assert list(columns) == ["event_id", "kind", "event_time", "product_id", "amount_cents", "rating", "text"]
    assert columns["event_time"] == "TIMESTAMP(3) *ROWTIME*"

    [plan] = flink.gateway.query("EXPLAIN CHANGELOG_MODE SELECT * FROM unique_events")
    assert "changelogMode=[I]" in plan["result"]
    assert plan["result"].count("changelogMode=[") == plan["result"].count("changelogMode=[I]")

    windows = flink.gateway.query("""
        SELECT window_start, SUM(amount_cents) AS cents
        FROM TABLE(TUMBLE(TABLE unique_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
        GROUP BY window_start, window_end""")
    assert windows == [{"op": "INSERT", "window_start": "2026-01-15T10:00:00", "cents": 100}]
