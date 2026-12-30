"""The tables between Kafka and the SQL files, and the checks that must pass before any event is sent."""

import re
from pathlib import Path

SQL = Path(__file__).parents[2] / "sql"

METRICS = {
    "window_start": "TIMESTAMP(3)",
    "window_end": "TIMESTAMP(3)",
    "window_size_seconds": "INT",
    "product_id": "BIGINT",
    "order_count": "BIGINT",
    "order_amount_cents": "BIGINT",
    "review_count": "BIGINT",
    "negative_review_count": "BIGINT",
    "avg_rating": "DECIMAL(10, 6)",
    "negative_review_pct": "DECIMAL(10, 6)",
}
# The columns of each result, in the order that the shared interface (SHOPIL-51) sets.
RESULTS = {
    "metrics_1m": METRICS,
    "metrics_5m": METRICS,
    "top2_1m": METRICS | {"rank": "BIGINT"},
    "alerts_1m": METRICS | {"alert_type": "STRING", "negative_review_threshold": "INT"},
}
EMPTY_WITHOUT_REVIEWS = {"avg_rating", "negative_review_pct"}


def source_table(topic, bootstrap, group):
    return f"""CREATE TEMPORARY TABLE shopil_events (
  event_id STRING,
  kind STRING,
  event_time TIMESTAMP(3),
  product_id BIGINT,
  amount_cents BIGINT,
  rating INT,
  `text` STRING,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '{topic}',
  'properties.bootstrap.servers' = '{bootstrap}',
  'properties.group.id' = '{group}',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.fail-on-missing-field' = 'true',
  'json.timestamp-format.standard' = 'SQL'
)"""


def sink_table(result, topic, bootstrap):
    columns = ",\n".join(f"  `{name}` {kind}" for name, kind in RESULTS[result].items())
    return f"""CREATE TEMPORARY TABLE sink_{result} (
{columns}
) WITH (
  'connector' = 'kafka',
  'topic' = '{topic}',
  'properties.bootstrap.servers' = '{bootstrap}',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'sink.delivery-guarantee' = 'at-least-once'
)"""


def read_sql(folder=SQL):
    """Return the views in order, and the SELECT of each result's insert."""
    files = {path.name: path.read_text(encoding="utf-8").strip().removesuffix(";") for path in sorted(folder.glob("*.sql"))}
    for name, text in files.items():
        if ";" in text:
            raise ValueError(f"{name} must hold exactly one statement")
    views = [text for name, text in files.items() if name.startswith("0")]
    selects = {}
    for name, text in files.items():
        if name.startswith("0"):
            continue
        insert = re.fullmatch(r"INSERT INTO sink_(\w+)\s+(SELECT\s.*)", text, re.DOTALL)
        if not insert or insert[1] not in RESULTS or insert[1] in selects:
            raise ValueError(f"{name} must be the only INSERT INTO for one of {', '.join('sink_' + r for r in RESULTS)}")
        selects[insert[1]] = insert[2]
    if missing := RESULTS.keys() - selects.keys():
        raise ValueError(f"No SQL file fills {', '.join(sorted(missing))}")
    return views, selects


def statement_set(selects):
    """All four inserts as one block, so that Flink runs them as one job."""
    inserts = "\n".join(f"INSERT INTO sink_{result}\n{select};" for result, select in selects.items())
    return f"STATEMENT SET BEGIN\n{inserts}\nEND"


def check_columns(gateway, result, select):
    """INSERT matches columns by position, so Flink itself accepts two swapped counters."""
    gateway.query(f"CREATE TEMPORARY VIEW check_{result} AS {select}")
    columns = gateway.query(f"DESCRIBE check_{result}")
    actual = {column["name"]: family(column["type"]) for column in columns}
    expected = {name: family(kind) for name, kind in RESULTS[result].items()}
    if list(actual.items()) != list(expected.items()):
        raise ValueError(f"sink_{result} expects the columns {expected} but its SQL returns {actual}")
    if never_empty := {column["name"] for column in columns if not column["null"]} & EMPTY_WITHOUT_REVIEWS:
        raise ValueError(f"{result}: {', '.join(sorted(never_empty))} must be NULL without reviews")


def family(kind):
    name = kind.partition("(")[0].split()[0]
    return "STRING" if name in ("CHAR", "VARCHAR") else name


def check_plan(gateway, block):
    """Return the plan, after checking that no result can change after it was sent."""
    plan = gateway.query(f"EXPLAIN CHANGELOG_MODE {block}")[0]["result"]
    modes = set(re.findall(r"changelogMode=\[(.*?)\]", plan))
    if modes != {"I", "NONE"}:  # NONE marks the sinks, which send nothing on.
        raise ValueError(f"Every result must be final, but the plan has the changes {sorted(modes)}")
    return plan
