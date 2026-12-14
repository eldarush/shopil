# Assignment 2 · release evidence audit

This is the Crew team's offline verification step. The driver and database consumer remain independent. Run from the repository root after collecting the [agent traces and human comparison sheets](../crew/README.md). No model or service is called during the audit.

```mermaid
flowchart LR
  K[Kafka source and closed sinks] --> T[SQLite and frozen DuckDB history]
  T --> S[One immutable snapshot per question]
  S --> A[Analyst reads two tools]
  A --> P[Actor proposes an action]
  P --> C[Critic reads original rows]
  S --> C
  C -->|Feedback on same digest, up to 3 attempts| A
  C --> G[Validate identity, citations, units and verdict]
  G -->|Approved only| U[Hebrew manager view]
  G --> L[Per-attempt audit]
  L --> R[Offline verification and human checks]
```

## Release checklist

- Start the pinned workshop services and the Flink SQL job on new topics. Use the evidence lane's consumer before sending A. Follow the workshop and verify B at offset 16. Never read comparison files into the agents.
- After B, capture S1 and start the answer with a new barrier. Start LATE only after ready. Wait for C sink keys and consumer progress before release. Capture S2 **after** the first answer completes. Use synchronized UTC clocks for real observations. Expected offsets and totals below are assertions only.
- Run the correction, reviews, open-window cases and the two labeled failure simulations. Provide two human checks for the ordinary S1 and S2 approvals. Include real screenshots and the SQL comparison artifacts alongside the report.
- The run folder name must match manifest.run_id. Supply manifest.json with job_id, source_topic and four topics, results/{A,B,LATE,C}.json with run_id, phase, source_next_offset and observed_at, snapshots/<id>.json, agents/<id>/<uuid>.json, reviews/<id>.json and cases.json. Use the exact UUID filenames for the selected executions. Retain failed trials independently.
- Record each trace once. Each manifest topic must have an offset in both snapshots. Include B receipt IDs, s016, s017 and the SQL report's source_ids in S2. The final pair of SQL amounts is 42000 and 43000 agorot. Inspect SQL selection and the late-order explanation manually.

Example cases.json structure (replace every placeholder with a different actual 32-hex-digit filename from the run)

```json
{
  "S1": "<ordinary B answer>.json",
  "S2": "<ordinary C answer>.json",
  "correction": "<unit experiment>.json",
  "reviews": "<product six>.json",
  "open": "<open window>.json",
  "three_rejections": "<simulation one>.json",
  "malformed": "<simulation two>.json"
}
```

```powershell
uv run --directory a2/crew --locked python -m pytest -qs ../demo/tests/test_c10.py
uv run --directory a2/crew --locked python ../demo/audit_run.py "$PWD\Output\<run_id>"
```

The audit exits nonzero for missing, inconsistent or simulated mandatory artifacts. On success, claims.json records each finding and the associated reads, attempt and publication status. An approved attempt can contain findings beyond those displayed. Inspect the approved plan for exact recommendation references. Never reuse a report after a failed rerun. This consistency check cannot authenticate human signatures, detect all fabricated observations or establish the semantic correctness of a decision. Review the source captures, screenshots and explanations directly before packaging.

## Expected evidence fields

Capture must echo the request_id exactly and print the absolute snapshot path. Store an ordinary S1 after B and use those same bytes for the currency challenge. Use a fresh ID for each other question. Match the signed sheet to both the selected trace name and its approved plan hash. Compare only after the answer finishes.

Use the four manifest topic names, partition 0 and next_offset for each cursor. Read s016 (review) and s017 (order) from the original topic with their seven unchanged payload fields, partition and offset. The B receipt includes its UTC observed_at and the exact seven closed evidence IDs from S1 in ids. Supply phase B. Refer to all three in the SQL report's source_ids. The offline comparison checks the two observed totals independently of model responses. It never supplies a number to a live agent. The cited_by field lists the recommended products that cite the underlying row.
