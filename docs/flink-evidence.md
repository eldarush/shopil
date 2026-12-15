# ShopIL · Flink and CrewAI evidence

The [original contract](data-contract.md) defines historical products, UTC ranges, nulls and payment semantics. Keep the existing warehouse fixed during the experiment. Assignment 2 changes the source of the live windows to Kafka and Flink SQL and adds an Analyst before the Actor and Critic.

## Repository layout

| Responsibility | Source and tests | Runtime |
|---|---|---|
| History | [ETL](../etl/README.md), [batch launcher](../integration/batch.py), [readers](../data_access/batch.py) | Existing Assignment 1 lock and Batch group |
| Flink and notebook | `flink/`, with workshop attribution in `SOURCES.md`, original materials in `course_reference/`, authored modules in `src/shopil_flink/`, production SQL in `sql/` and behavioral checks in `tests/` | Isolated UV project following [streaming](../streaming/README.md) |
| Capture | `data_access/evidence_cli.py`, reusable readers and `data_access/tests/` | Use the data_access project from repository root so existing readers are importable |
| Decisions and display | [Crew runtime](../crew/src/shopil_crew/), [fixtures and tests](../crew/tests/) | Python 3.13.12, isolated Crew lock |
| Orchestration and verification | `integration/flink_demo.py`, [offline audit](../integration/audit_run.py), [review checklist](crew-audit.md) | Run the audit with the Crew environment |

The Flink, capture and demo paths describe the shared implementation contract. The Crew tests work before these processes arrive. Keep the workshop's input separate from the assignment's unchanged `input/` folder at the project root. The reference JSON is exclusively for independent checks. Publish generated files only in `Output/<run_id>/`. Use the root README and component READMEs for commands, `docs/` for the report and diagram, and descriptive test names.

## Process boundary

Run commands from the repository root. Use absolute file arguments, a fresh run ID and a timeout for each process. Pass arguments individually. A failed process never authorizes reuse of a previous answer.

The following commands are the integration targets for [Elad](https://privaterelay-team-yb37vjhl.atlassian.net/browse/SHOPIL-51) and [Tal](https://privaterelay-team-yb37vjhl.atlassian.net/browse/SHOPIL-52). The Crew commands already run independently. Elad owns the workshop, production SQL, root input and Flink lock. Tal develops with a private copy of the helper ZIP, his own data access lock and an isolated SQL experiment under `flink/experiments/sql_checks/`. The experiment reads production SQL without changing it.

```text
uv run --directory flink --locked python -m shopil_flink start --manifest M
uv run --project data_access --locked python -m data_access.evidence_cli consume --manifest M
uv run --directory flink --locked python -m shopil_flink phase --manifest M --phase B
uv run --project data_access --locked python -m data_access.evidence_cli capture --manifest M --warehouse W --request Q
uv run --directory crew --locked python -m shopil_crew answer --snapshot P --barrier D
uv run --directory crew --locked python -m shopil_crew ui --manifest M --warehouse W
uv run --project crew --locked python -m integration.audit_run RUN_DIRECTORY
uv run --directory flink --locked python -m shopil_flink cleanup --manifest M
```

These are command forms. On a healthy lab, start returns after one running job publishes M without sending events. Keep consume running. Wait for `consumer-ready.json` beside M after all four topic positions have been initialized in `results.sqlite3`. The driver issues the phase command once per phase, replacing B with A, B, LATE and C in order and pausing after B for S1. The notebook and driver must never send concurrently. Save artifacts before cleanup.

Each verified phase file carries cumulative `observed_keys` as arrays of result type, UTC start, UTC end and integer product ID. Include `sink_next_offsets` keyed by physical topic name on partition zero, even for silent topics. Elad verifies Kafka and Flink before returning. Tal separately verifies committed rows and cursor coverage before capturing or advancing. A replay can move a cursor without increasing the logical row count.

M is manifest.json. W is the fixed DuckDB file. Q is a UTF-8 JSON file containing request_id, question, start and end. The capture command writes exactly one absolute snapshot path P to stdout. Its filename must be the snapshot ID plus .json. Echo the request_id exactly. IDs use letters, digits, underscores, dots and hyphens, start with a letter or digit and use at most 128 characters. Never reuse the path or mutate a published capture.

D is an optional new directory. For the timing experiment, observe D/ready after binding the first snapshot, advance LATE and C with verified consumer progress and then create D/release. The controller waits up to 180 seconds. Only after the answer finishes should the second question capture its own snapshot. Normal UI requests run without the barrier.

## Files and units

- For the supplied exercise freeze all seven observed B rows in S1 and all 19 C rows in S2. Keep four topic cursors even when the five-minute topic is silent. Preserve the seven original IDs in S2. The report covers all products even when the question asks about one product. Include the 13 metric IDs and three source proof IDs in its lineage.
- For test comparisons only, the helper ZIP maps the four families in order to `minute_windows`, `five_minute_windows`, `top2` and `alerts` under each phase of `expected_by_phase`. Compare by key, including missing and extra rows. Preserve nulls and round only the rating average and percentage to two places for comparison.
- `manifest.json` records schema_version 1, run_id, bootstrap_servers, source_topic, job_id, workshop revision and topics keyed by metrics_1m, metrics_5m, top2_1m and alerts_1m. Use new single-partition topics. Record run_id, phase, observed_at, source_next_offset and observed keys for A, B, LATE and C in `results/<phase>.json`.
- `snapshots/<snapshot_id>.json` includes schema_version 1, run_id, request_id, snapshot_id, question, start, end, captured_at, history_version, offsets, rows, products, availability, reconciliation and source_evidence. Use timezone-aware UTC timestamps and half-open ranges. Hash the original bytes with SHA-256. Capture the SQLite rows and next_offset per topic and partition together. Keep separately observed engine metrics timestamped.
- Give each record a unique evidence_id within its snapshot, a source, units and applicable time bounds. Keep evidence IDs stable across captures of the same logical result. The result key is run, family, window_start, window_end and product_id. Use result_type for the family, integer product_id and order_amount_cents, window_size_seconds, order_count, review_count, negative_review_count, nullable avg_rating and negative_review_pct. Include rank or alert_type and negative_review_threshold when applicable.
- Include only observed final results in rows. Availability records contain product_id, result_type, window_start, window_end and status final or no_final_result. Include the open minute even when the result list is empty. A missing result has no numeric value. Keep the mart's paid revenue in decimal ILS strings separately from stream agorot with unknown payment status.
- Keep reconciliation null until the required windows are final. Then include the SQL range, minute_cents, five_minute_cents, delta_cents and source_ids. The late source records keep the original seven event fields plus source coordinates. Cite both late events and the observed B receipt. Include phase B, observed_at and the exact seven S1 result evidence IDs in the receipt's ids array. See the [audit checklist](crew-audit.md).
- Answers contain status, snapshot_id, plan and feedback. Only approved carries a plan. Other statuses clear the current recommendation. Only an explicit approval after independent source reads may enter history. Keep the private per-attempt logs under `agents/<snapshot_id>/` and the two signed comparisons under `reviews/`.

Review [the synthetic fixtures](../crew/tests/fixtures/) for example records. They exercise the isolated reader and are deliberately incomplete as live captures. Never use their values, simulated providers or test snapshots as release inputs.
