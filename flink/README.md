# ShopIL Flink SQL

Kafka events are cleaned by two views, and then summed per minute:

| File | View | What it does |
| --- | --- | --- |
| `sql/01_valid_events.sql` | `valid_events` | Keeps orders with `amount_cents` ≥ 0, and reviews with a rating of 1–5 and text that is not blank. |
| `sql/02_unique_events.sql` | `unique_events` | Keeps the first valid copy of each `event_id` to reach Flink. |
| `sql/03_metrics_1m.sql` | `metrics_1m` | Calculates six metrics per product and minute, when the minute closes. |
| `sql/11_insert_metrics_1m.sql` | – | Sends `metrics_1m` to the Kafka table `sink_metrics_1m`. |

`valid_events` reads from the source table `shopil_events`. Every window reads from `unique_events`.

## Minute metrics

- A minute includes its start and excludes its end: an event at 10:01:00.000 belongs to the second minute.
- Orders and reviews are counted in one pass, without a join. A join would repeat an order once for every review of the same product.
- Without reviews, the average rating and the negative percentage are `NULL`. Zero would claim a very bad rating. Without orders, the count and the amount are 0.
- Flink does not round the averages. Only the checks compare them to two decimal places.

## Limits of the deduplication

- Flink remembers every `event_id` it has accepted, so its state grows with the number of IDs. No expiry time (TTL) is set, because the assignment has only 25 events. A long-running job would need one, and a copy arriving after it expired would be counted again.
- It removes repeated business events from the source. It is not an end-to-end exactly-once guarantee: the Kafka sinks are at-least-once and can still repeat a result.

## Tests

The SQL tests need a running Flink. Without it they are skipped, also in GitHub CI, so a green CI does not mean the SQL was tested. From the repository root, with Docker running:

```powershell
docker compose --project-name flink-lesson --file flink/course_reference/flink_workshop/docker-compose.yml up --detach
uv run --directory flink --locked python -m pytest -q -rs
docker compose --project-name flink-lesson --file flink/course_reference/flink_workshop/docker-compose.yml stop
```

Each test run uses its own Kafka topics and deletes only those. [Workshop attribution](SOURCES.md).
