# Evidence retrieval

SHOPIL-26–30 supply predefined SQL queries and a frozen evidence package. Each question needs one internally consistent SQLite read, including the checkpoint and watermark, and the completed historical batch output. Historical paid revenue and streaming order amounts must stay separate.

## Evidence payload

Build an `EvidenceSource` with row dictionaries for each metric or result set, then
create one `EvidencePackage(question=question, sources=(...))` per capture. The
async capture function passes `package.model_dump(mode="json")` to
`ChatService`. The service already reuses the serialized payload for every
attempt.

Each source supplies a relation, metric, units, identifier columns, and a
half-open time range (`time_coverage="bounded"`). Use dates for historical calendar-day ranges and
timezone-aware datetimes for stream ranges. Streaming window sources include
the committed checkpoint, watermark (which can be null before the first
accepted event), and window state. Use separate sources for open and closed
windows. Encode exact decimal ILS values as strings and stream amounts as
integer agorot. An empty row list represents an empty result set. Zero is a
value in a returned row.

When no paid orders or cleaned reviews exist anywhere in the completed warehouse,
product mart rows remain available with zero counts/revenue and a null average.
Their `time_coverage="no_observed_history"` explicitly requires two null time bounds;
it is historical-only and cannot carry streaming metadata. This avoids assigning
the configured question dates to full-history metrics without observed coverage.
Date-filtered aggregates still report their requested range, even when their value
is zero. An absent product still has no metric rows.

See the [shared contract](https://privaterelay-team-yb37vjhl.atlassian.net/browse/SHOPIL-9)
and [synthetic payload](../tests/fixtures/evidence_snapshot.json). The payload
does not require a confirmed cross-source product mapping. Keep historical and
stream values separate until the team validates the mapping and semantics.

## Read streaming state

`read_stream_snapshot(Path(...))` in `data_access.streaming` opens the running
engine's SQLite file read-only. It returns detached window rows, review alerts,
counters, checkpoint, and watermark from one SQLite read transaction. The keys
`order_state` and `review_state` contain open windows. The keys
`realtime_revenue` and `review_windows` contain closed windows. Amounts remain
integer agorot and time values ending in `_ms` are UTC epoch milliseconds.
The caller can build per-question evidence after the reader closes the transaction.

## Read historical evidence

`read_batch_sources(warehouse, start=..., end=..., product_id=...)` in
`data_access.batch` reads the completed warehouse in one read-only transaction.
Pass a half-open range of calendar dates and an optional historical product ID.
Order filters use the stored calendar dates. Review timestamp filters use UTC
midnights, matching the course fixture. The materialized product mart is
full-history and carries its own observed coverage. Keep its totals separate
from the date-filtered paid-order totals. Amounts are serialized as exact ILS
decimal strings.

## Map stream products to history

`read_product_history(warehouse, product_ids)` in `data_access.history` returns one
full-history mart row per requested product, including its category. A missing or
duplicate product raises `ValueError`. `read_history_manifest(warehouse)` reports the
covered dates as half-open ranges and a `history_version` hashed from the rows, so
rebuilding unchanged data keeps the same version.

This project has its own lock. From the repository root, run its tests, then compare a
warehouse with the Assignment 1 batch evidence and save the result in a new directory:

```text
uv run --project data_access --locked python -m pytest -q data_access/tests
uv run --project data_access --locked python -m data_access.verify_history --warehouse WAREHOUSE --batch-evidence A1_COMPARISON_JSON --output Output/RUN_ID
```

## Store Flink results

```text
uv run --project data_access --locked python -m data_access.evidence_cli consume --manifest M
```

The command reads the four result topics named in the manifest and runs until Ctrl+C.
Beside the manifest it creates `results.sqlite3`, and `consumer-ready.json` once every
topic is positioned. Each result and its next Kafka offset are saved in one transaction,
so a restart continues from SQLite and never from Kafka's own committed offsets.

A malformed result or an unknown topic stops the command with its topic and offset. The
saved position does not move.

Kafka can deliver the same result again at a new offset. An identical repeat keeps the
first row and only moves the position. A different result for the same run, type, window
and product stops the command, keeps the first row, and saves both versions with their
offsets in `conflicts`. This protects results. Repeated source events such as `s002` are
removed earlier, by `event_id`, in Flink SQL.

To repeat the interruption and replay checks, use a disposable Kafka broker and a new
directory for each:

```text
uv run --project data_access --locked python -m data_access.verify_consumer --bootstrap-servers SERVERS --output Output/RUN_ID
uv run --project data_access --locked python -m data_access.verify_replay --bootstrap-servers SERVERS --output Output/RUN_ID
```

## Report what is missing

`data_access.availability` builds the citable records for one question from the saved
results. It never reads the reference checks file.

- `read_final_rows` returns the results whose whole window is inside the UTC range, each
  with an `evidence_id` that stays the same in every snapshot.
- `build_availability` compares them with every requested product and window. A missing
  metric row becomes `no_final_result` with no number, never zero. It can mean an open
  window or a product without events. Missing ranks and alerts are normal and not listed.
- `build_history_records` keeps paid ILS from the mart separate from stream agorot, with
  the dates covered by orders and by reviews.
- `report_sources` returns the IDs that the window gap report must cite, or `None` until
  every phase C result, the phase B receipt and all late source events are present. It
  learns what to wait for from the published `results/<phase>.json` files. Evidence from
  another run raises `ValueError`.

## Freeze the evidence for one question

```text
uv run --project data_access --locked python -m data_access.evidence_cli capture --manifest M --warehouse W --request Q
```

`Q` is a JSON file with `request_id`, `question`, `start` and `end`. The command saves
everything the agents may read as `snapshots/<request_id>.json` beside the manifest and
prints that absolute path. The SHA-256 of the file goes to stderr.

- Results and Kafka positions come from one SQLite read transaction. A result saved
  meanwhile appears only in the next snapshot. SQLite runs in WAL mode so that the
  consumer can keep saving, so do not copy `results.sqlite3` alone while it runs.
- A snapshot appears complete or not at all, and is never replaced. Repeating a request
  fails. The same question with a new `request_id` gets a new snapshot.
- The phase B receipt is attached once `results/B.json` exists, and the late events once
  `late-events.json` exists. Save them before the capture that should explain the gap.

The command does not check whether the consumer is behind Kafka. Check that first.

### The gap report

`reconciliation` explains why the one-minute total and the five-minute total of the same
period differ. An event that arrives after its minute closed still counts in the five
minutes, if they are open. For the assignment's data the totals are 42,000 and 43,000
agorot, and the late order `s017` is the whole gap of 1,000.

`data_access.reconciliation` sums the two families separately in SQL, in the same
transaction as the rows. Ranks and alerts are not summed. The report holds the SQL with its
parameters, and the IDs of every metric row, the phase B receipt and the late events.

| Situation | What happens |
| --- | --- |
| Before phase C, or a result, the receipt or a late event is missing | `reconciliation` is `null` |
| The final five-minute windows do not cover exactly the period of the question | `reconciliation` is `null` |
| The late orders do not add up to the gap | the capture fails |
| A result that phase C did not report, another run, or a receipt from after the late events | the capture fails |

## Save the late events

```text
uv run --project data_access --locked python -m data_access.evidence_cli late-events --manifest M
```

Run it after phase LATE. It reads the source topic from the next offset of phase B up to
that of phase LATE, saves those events once as `late-events.json` beside the manifest and
prints the path. Each record keeps the seven source fields, its topic, partition, offset
and `sent_at`. An event sent before phase B was observed raises an error, because it would
not prove that the window had already closed. The command uses its own consumer group.

## Compare a run with the reference

```text
uv run --project data_access --locked python -m data_access.compare_phases RUN_DIRECTORY --reference REFERENCE_JSON --output NEW_FILE
```

The command compares the rows of A, B, LATE and C by key and field. It lists missing,
unexpected, changed and conflicting results, and exits with an error if there are any.
Averages and percentages are compared to two decimal places, everything else exactly. The
`sink_next_offsets` in each phase file tell which rows existed at that phase. Add
`--wait SECONDS` when the consumer may still be reading.

This is for checking a finished run. The code that serves the agents must never read the
reference file, and a test enforces that.
