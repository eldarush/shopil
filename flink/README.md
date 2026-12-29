# ShopIL Flink SQL

Kafka events pass through two views before any window is calculated:

| File | View | What it does |
| --- | --- | --- |
| `sql/01_valid_events.sql` | `valid_events` | Keeps orders with `amount_cents` ≥ 0, and reviews with a rating of 1–5 and text that is not blank. |
| `sql/02_unique_events.sql` | `unique_events` | Keeps the first valid copy of each `event_id` to reach Flink. |

Both read from the source table `shopil_events`. The windows read from `unique_events`.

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
