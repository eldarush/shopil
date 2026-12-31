import pytest
from conftest import create_sink, read_sink, run_files
from shopil_flink.gateway_contract import SQL

EVENTS = "five_minute_events.jsonl"


@pytest.fixture(scope="module")
def results(flink):
    create_sink(flink, "metrics_1m")
    create_sink(flink, "metrics_5m")
    run_files(flink, "03_metrics_1m.sql", "04_metrics_5m.sql", "11_insert_metrics_1m.sql", "12_insert_metrics_5m.sql")
    rows = read_sink(flink, 8)
    assert len(rows) == 8
    return {(row["window_size_seconds"], row["window_start"][11:16], row["product_id"]): row for row in rows}


def metrics(row):
    average, percent = (value if value is None else round(value, 2) for value in list(row.values())[8:])
    return (*list(row.values())[4:8], average, percent)


def test_five_minutes_are_calculated_from_the_events(results):
    five = {key[1:]: metrics(row) for key, row in results.items() if key[0] == 300}
    assert five == {
        # Four ratings from the first minute and one from the second: 10 / 5 = 2.
        # Averaging the two minute averages would give 3.
        ("10:00", 1): (4, 1111, 5, 4, 2, 80),
        ("10:00", 2): (1, 50, 0, 0, None, None),
        # 10:04:59.999 belongs to the first window and 10:05:00.000 to the second.
        ("10:05", 1): (1, 7, 0, 0, None, None),
    }
    assert results[300, "10:00", 1]["window_end"] == "2026-01-15 10:05:00"


def test_late_events_count_in_five_minutes_but_not_in_the_closed_minute(results):
    # The late order of 1000 and the late rating of 2 came after 10:01:06 had closed the first minute.
    assert metrics(results[60, "10:00", 1]) == (1, 100, 3, 3, 1, 100)
    minutes = sum(row["order_amount_cents"] for (size, start, _), row in results.items() if size == 60 and start < "10:05")
    five = sum(row["order_amount_cents"] for (size, start, _), row in results.items() if size == 300 and start < "10:05")
    assert five - minutes == 1000


def test_both_windows_use_the_same_metric_definitions():
    minute, five = ((SQL / name).read_text(encoding="utf-8").partition("CREATE ")[2]
                    for name in ("03_metrics_1m.sql", "04_metrics_5m.sql"))
    assert five == minute.replace("metrics_1m", "metrics_5m").replace("60 AS", "300 AS").replace("'1' MINUTE", "'5' MINUTE")
