# ShopIL CrewAI assistant

[Project setup](../README.md) · [Evidence contract](../docs/flink-evidence.md) · [Release audit](../docs/crew-audit.md)

Assignment 2 retains the [A1 evidence rules](../docs/data-contract.md), approved-only history and RTL Gradio design. The root 3.14 lock stays independent. From a Windows PowerShell terminal in Cursor at repository root, use UV 0.11.26, Python 3.13.12 and a local Ollama server with qwen3:4b-instruct.

```powershell
uv sync --directory crew --locked
uv run --directory crew --locked python -m shopil_crew.provider
uv run --directory crew --locked python -m pytest -q
```

The local package lives under `src/shopil_crew/`. Run it from an editable UV checkout so the UI can locate the sibling data access project. The second command makes a real loopback structured-output request and prints runtime versions. Set SHOPIL_MODEL in the shell to change the installed model. See .env.example. No API key required. Tested lock includes CrewAI 1.15.52, Gradio 6.33.0 and Pydantic 2.12.5. The schema tests run offline. Never use the instructor's expected checks as evidence.

## Three-agent smoke

Each attempt builds fresh agents and tasks, using CrewAI sequential execution and actual typed task contexts. The local BaseLLM adapter uses Ollama structured generation. The final task stores Evaluation, while the Actor task retains the plan. To exercise the transport on a small synthetic question, set `$env:SHOPIL_SMOKE="1"`, run `uv run --directory crew --locked python -m pytest -qs tests/test_sequence.py` and then `Remove-Item Env:SHOPIL_SMOKE`. The offline test substitutes typed responses inside a real Crew.

## Snapshot v1

The examples in tests are hand-written development inputs from the team plan. A Snapshot owns the UTF-8 bytes and hashes them with SHA-256. Each read returns a fresh copy. Call read_evidence with snapshot_id and optional result_type, product_id or evidence_ids. read_product_context requires snapshot_id and product_ids. The tool preserves frozen review excerpts, product and historical fields. Missing records return an empty list. Filter validation runs before access and foreign IDs fail. No tool accepts a path or SQL. Run pytest with -s tests/test_evidence.py to capture synthetic receipts.

## Independent verification

Both Analyst and Critic must read both tools separately. The gate reconciles returned IDs against the exact snapshot, role, attempt and digest, then checks each reported metric including nulls, units, source and bounds. The gate is deliberately stricter than optional historical lookups. Run tests/test_checks.py for borrowed receipt and mismatch cases.

## Priority rule

A final alerts_1m row with at least three negatives inside the UTC half-open interval warrants inspection. Otherwise monitor, or explicitly report insufficient evidence. Rank and order value never increase priority. Display cents using Decimal. SQL supplies the aggregate figures. Keep historical paid ILS separate and show the SQL gap with the Kafka late events and B receipt. The Actor selects a scoped priority and action. The renderer binds every number and the publication check reconstructs each cited message. See tests/test_policy.py.

## Processing a question

From repository root, use an absolute path to a published snapshot. An optional, **fresh** barrier directory pauses the first question while the consumer advances.

```powershell
$r = "$PWD\Output\<run_id>"
uv run --directory crew --locked python -m shopil_crew answer --snapshot "$r\snapshots\<S1>.json" --barrier "$r\question1"
uv run --directory crew --locked python -m shopil_crew answer --snapshot "$r\snapshots\<S2>.json"
```

The demo driver observes question1/ready after S1 binding. In a second terminal drive LATE then C, verify the durable keys and create question1/release within 180 seconds. Only then capture a separate S2. Names under snapshots must equal the snapshot_id and the run folder must equal run_id. Keep snapshots immutable. No barrier is needed for ordinary questions.

Each attempt gives both reading agents two mandatory BaseTool invocations from inside their tasks and each of three agents one local inference. The Analyst selects a focus and limitation over the observed rows. The Actor chooses actions from the policy-safe options and explicitly reselects disputed currency displays on revision. Evidence values, types and Hebrew numeric clauses are projected deterministically. The Critic sees the actual proposal and an independent lookup of its citations. A verdict alone cannot bypass the checks. Focused Hebrew questions can specify a product number. The interval comes from UTC fields, not natural-language date parsing.

The controller allows at most three full attempts on one SHA-256 digest. Malformed outputs and provider errors stop the request. JSON stdout includes status, snapshot_id, plan and feedback. Exit 1 signals a logged runtime error. The manager only sees approved plans. Each execution has a separate agents/<snapshot_id>/<uuid>.json under the run, including model choices, task order, receipts, retries and approved-only history. Keep logs private. tests/test_controller.py uses labeled simulations to exercise boundary cases.

## Capture adapter

The manager stores requests/<uuid>.json with request_id, question, start and end in the run directory. It executes `uv run --project data_access --locked python -m data_access.evidence_cli capture --manifest M --warehouse W --request Q` once per submission. Q is the absolute JSON path. The evidence process must echo request_id unchanged in the frozen snapshot, print a single fresh, absolute snapshot path and exit successfully. Another process runs the answer command against that file. The adapter rejects mismatched question, range, identity, digest changes, stale replies and invalid publication envelopes. The per-session token drops out-of-order completions. Rejected drafts stay in private agent logs for a separate review panel. Tests replace only the process boundary. The release path has no fixture selector.

## Hebrew manager page

```powershell
uv run --directory crew --locked python -m shopil_crew ui --manifest "$r\manifest.json" --warehouse "D:\path\warehouse.duckdb"
```

Open the printed loopback URL. Use the first minute after B. For the gap question after C select 10:00–10:05 UTC. Submit once per question. Inspect each table and its own chart in integer agorot. Bar length is relative to that chart's maximum. Expand the source panel for raw facts. Only the diagnostics panel contains rejected drafts. No action is executed. Close with Ctrl+C. This command requires the running evidence lane and warehouse.

For isolated browser QA only, execute `uv run --directory crew --locked python tests/test_app.py`. On localhost:58744 use 1, 2, rejected and error to render synthetic states. This preview bypasses capture and inference and cannot serve as submission evidence.

## Correction and quality experiment

For a minute recommendation, the Critic sees the shekel amount extracted from the actual draft beside an independent conversion of the cited minute row. For a reconciliation question, verify the product's priority against its closed minute alert and the store totals against the SQL report, B receipt and late events. A product's five-minute amount can legitimately differ from its one-minute amount. Run `uv run --directory crew --locked python -m pytest -q tests/test_quality.py` to check these inputs offline. Only the live experiment below tests the model's verdict.

Collect **real** S1 and S2. Take two additional captures with the warehouse and running consumer. Ask “מה דירוג ביקורות מוצר 6 בזרם?” over the observed minutes and “מה סכום ההזמנות בחלון 10:05 עד 10:06?” over that UTC minute. Run the standard answer command once for each fresh snapshot. Look for unavailable rating and unknown amount. A zero result is a different observation.

```powershell
$s1 = "$r\snapshots\<S1>.json"
$s2 = "$r\snapshots\<S2>.json"
uv run --directory crew --locked python -m shopil_crew.quality correction --snapshot $s1
uv run --directory crew --locked python -m shopil_crew.quality sheet --snapshot $s1
uv run --directory crew --locked python -m shopil_crew.quality sheet --snapshot $s2
uv run --directory crew --locked python tests/simulations.py --snapshot $s1
```

The experiment intentionally replaces ₪100.00 with ₪10,000 in the first Actor draft only. A valid run requires a **false model verdict** with an explanation, an Actor selection of 100.00 on retry, unchanged IDs and a new positive evaluation. A programmatic veto without a Critic rejection fails this experiment. Inspect the trace even after approval. Keep failed trials. The simulations command prints two trace names for the three-rejection and malformed-verdict cases. Only these boundary checks use simulated verdicts for submission.

The sheet command creates unsigned reviews/<id>.json once, listing the exact ordinary trace filename, a hash of the approved plan and every cited ID. When there is more than one approval, add `--trace <filename.json>` to select the ordinary trace. The correction command also checks the actual first verdict, same digest, feedback about units and final Actor choice. Run one experiment at a time for that snapshot. A human must compare every cited ID in each approved ordinary answer with actual SQL output and Kafka evidence, enter expected and actual observations, and explicitly check all seven dimensions. Use one or more claims per cited ID. Sign with a name and UTC timestamp only after all checks succeed. Fix any discrepancy and repeat with fresh captures. Never use tests/test_quality.py synthetic snapshots in a submission.
