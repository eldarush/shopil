# ShopIL Flink SQL

## Running a job

With Docker running, from the repository root:

```powershell
docker compose --project-name flink-lesson --file flink/course_reference/flink_workshop/docker-compose.yml up --detach --wait
uv run --directory flink --locked python -m shopil_flink start --manifest C:\full\path\to\repo\Output\run-1\manifest.json
uv run --directory flink --locked python -m shopil_flink phase --phase A --manifest C:\full\path\to\repo\Output\run-1\manifest.json
uv run --directory flink --locked python -m shopil_flink cleanup --manifest C:\full\path\to\repo\Output\run-1\manifest.json
```

After Docker is up, Flink needs about ten more seconds. Until then `start` says that it is still starting, and creates nothing.

Run `phase` four times, in the order A, B, LATE, C. The path must be absolute. The folder's name is the run ID, and every run needs a new folder.

`start` works in this order, and sends no events:

1. Check that each query returns the right columns in the right order. `INSERT` goes by position, so Flink itself accepts two swapped counters.
2. Check the plan: every result must be final, never corrected later.
3. Create one topic for the events and four for the results. If one already exists, stop.
4. Start all four inserts as one job, and wait until it runs.
5. Write `manifest.json`. If it exists, the run is ready.

`cleanup` saves the run's messages to `flink/topics.json`, stops its job, and deletes only the topics that `start` created. It also works after a failed start, and a second time changes nothing.

The run's `flink/` folder keeps the full SQL (`job.sql`), the plan (`plan.txt`), the job graph (`job.json`) and the cleanup record. Docker has room for two jobs at a time.

## Phases

The late events change no result. From the results alone, "Flink read them and left the closed minute as it was" looks the same as "Flink did not read them yet". So `phase` asks Flink itself:

1. Refuse if an earlier phase is missing, or if this one was already sent.
2. Send the events, and read them back from Kafka.
3. Wait until Flink reports that it read the last event, and that its clock (watermark) reached all four sinks.
4. Wait for a checkpoint that started after that. It makes the sinks send everything they still hold.
5. Check that the right number of results is closed, and that no closed result changed.
6. Write `results/<phase>.json`. Without this file the next phase is refused.

| Phase | Next offset | Clock | Closed results (minute / five minutes / top 2 / alerts) |
| --- | --- | --- | --- |
| A | 15 | 10:00:59 | 0 / 0 / 0 / 0 |
| B | 16 | 10:01:01 | 4 / 0 / 2 / 1 |
| LATE | 18 | 10:01:01 | 4 / 0 / 2 / 1 |
| C | 25 | 10:05:01 | 9 / 4 / 5 / 1 |

- `results/observations/<phase>.json` keeps the raw readings: Kafka's receipts, the events read back, Flink's own metrics, the checkpoints and every result. `calculated_target` is what we calculated from the CSV. `flink` is what Flink reported.
- Flink reports the offset of the last event it read, so the next offset is one higher. The metric's name holds the run's topic, so another run cannot be mistaken for this one.
- Flink refreshes its metrics every few seconds, so a phase takes about ten seconds.
- If a phase fails after sending, `<phase>-failed.json` says why. Sending again would repeat events, so clean up and start a new run.
- `phase` does not know the correct values. `data_access.compare_phases` checks those against the reference file.

## Notebook

`02_ShopIL_Flink_CrewAI_HE.ipynb` runs the same commands step by step, with explanations in Hebrew: the four phases, the results of each, and why the totals differ. Run `uv sync` in `flink/`, choose `flink/.venv` as the kernel, and work on a copy in `Output/`, because running a notebook changes it. Run the cells one by one. The report that explains the gap needs the warehouse of assignment 1 in `runs/history/lab/`. Without it that cell only says so. The commands for the agents and the screen are only shown.

## Sending the events

`src/shopil_flink/producer.py` sends the 25 rows of `input/shopil_events.csv` to Kafka, in four phases: A (15), B (1), LATE (2) and C (7). The files in `input/` are the assignment's own, unchanged.

- Everything is sent, also the repeated `s002`, the rating of 6 (`s011`) and the blank text (`s012`). Removing them is the job of the SQL below.
- Rows go out in `send_order`, not by event time, because late events are part of the exercise.
- Only the format changes: SQL timestamps, real numbers, and `null` for an empty cell. `phase` and `send_order` are not sent.
- `send_phase` returns Kafka's receipt for every message. If one is missing it raises an error, and the run must start over: sending the phase again would repeat events. The `phase` command checks the order.
- `input/shopil_reference_checks.json` holds the expected results. It is only for checks, never for the producer or the agents.

## SQL

Kafka events are cleaned by two views. Four results are calculated from them, each with its own insert:

| File | View | What it does |
| --- | --- | --- |
| `sql/01_valid_events.sql` | `valid_events` | Keeps orders with `amount_cents` ≥ 0, and reviews with a rating of 1–5 and text that is not blank. |
| `sql/02_unique_events.sql` | `unique_events` | Keeps the first valid copy of each `event_id` to reach Flink. |
| `sql/03_metrics_1m.sql` | `metrics_1m` | Calculates six metrics per product and minute, when the minute closes. |
| `sql/04_metrics_5m.sql` | `metrics_5m` | Calculates the same six metrics per product and five minutes. |
| `sql/11_insert_metrics_1m.sql` | – | Sends `metrics_1m` to the Kafka table `sink_metrics_1m`. |
| `sql/12_insert_metrics_5m.sql` | – | Sends `metrics_5m` to `sink_metrics_5m`. |
| `sql/13_insert_top2_1m.sql` | – | Ranks the two best sellers of each closed minute into `sink_top2_1m`. |
| `sql/14_insert_alerts_1m.sql` | – | Sends each closed minute with three or more negative reviews to `sink_alerts_1m`. |

`valid_events` reads from the source table `shopil_events`. Both windows read from `unique_events`. The ranking and the alerts read from `metrics_1m`.

## Minute metrics

- A minute includes its start and excludes its end: an event at 10:01:00.000 belongs to the second minute.
- Orders and reviews are counted in one pass, without a join. A join would repeat an order once for every review of the same product.
- Without reviews, the average rating and the negative percentage are `NULL`. Zero would claim a very bad rating. Without orders, the count and the amount are 0.
- Flink does not round the averages. Only the checks compare them to two decimal places.

## Five-minute metrics

An event that arrives after its minute has closed is missing from the minute rows, but still counts in the five minutes if they are open. In the assignment's data the late order `s017` makes the difference: the minutes add up to 42,000 agorot and the five minutes to 43,000. This is why the five minutes are calculated from the events and not from the minute rows.

## Ranking and alerts

- Only products with an order are ranked, by amount. On a tie the lower product ID comes first. With one seller there is one row.
- An alert needs three reviews rated 1 or 2 in the same closed minute. Five-minute results never raise one.

## Limits of the deduplication

- Flink remembers every `event_id` it has accepted, so its state grows with the number of IDs. No expiry time (TTL) is set, because the assignment has only 25 events. A long-running job would need one, and a copy arriving after it expired would be counted again.
- It removes repeated business events from the source. It is not an end-to-end exactly-once guarantee: the Kafka sinks are at-least-once and can still repeat a result.

## Tests

The SQL tests need a running Flink. On your computer they are skipped without it. GitHub CI (`.github/workflows/flink.yml`) starts Kafka and Flink itself, and there a missing Flink is an error. `test_phases.py` needs no Flink: it uses a pretend one that can lag or give wrong results. `test_full_run.py` checks the whole path, from the 25 events to the rows in SQLite. It also needs the `data_access` project. From the repository root, with Docker running:

```powershell
docker compose --project-name flink-lesson --file flink/course_reference/flink_workshop/docker-compose.yml --file flink/docker-compose.tests.yml up --detach --wait
uv run --directory flink --locked python -m pytest -q -rs -n 3 --dist loadfile
docker compose --project-name flink-lesson --file flink/course_reference/flink_workshop/docker-compose.yml --file flink/docker-compose.tests.yml stop
```

`docker-compose.tests.yml` adds two settings to the course's Flink: room for four jobs, and metrics that refresh every second. `-n 3` runs three test files at a time, which takes about one minute instead of two. More than three can fill all four places. With the course's file alone, run the tests without `-n 3 --dist loadfile`.

Each test run uses its own Kafka topics and deletes only those. [Workshop attribution](SOURCES.md).
