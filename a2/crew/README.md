# ShopIL · Hebrew operations desk

Assignment 2 retains the [A1 evidence rules](../../docs/data-contract.md), approved-only history and RTL Gradio design. The root 3.14 lock stays independent. From a Windows PowerShell terminal in Cursor at repository root, use UV 0.11.26, Python 3.13.12 and a local Ollama server with qwen3:4b-instruct.

```powershell
uv sync --directory a2/crew --locked
uv run --directory a2/crew --locked python -m crew_cli.provider
uv run --directory a2/crew --locked python -m pytest -q
```

The second command makes a real loopback structured-output request and prints runtime versions. Set SHOPIL_MODEL in the shell to change the installed model. See .env.example. No API key required. Tested lock includes CrewAI 1.15.52, Gradio 6.33.0 and Pydantic 2.12.5. The schema tests run offline. Never use the instructor's expected checks as evidence.

## Three-agent smoke

Each attempt builds fresh agents and tasks, using CrewAI sequential execution and actual typed task contexts. The local BaseLLM adapter uses Ollama structured generation. The final task stores Evaluation, while the Actor task retains the plan. To exercise the transport on a small synthetic question, set `$env:SHOPIL_SMOKE="1"`, run `uv run --directory a2/crew --locked python -m pytest -qs tests/test_c2.py` and then `Remove-Item Env:SHOPIL_SMOKE`. The offline test substitutes typed responses inside a real Crew.

## Snapshot v1

The examples in tests are hand-written development inputs from the team plan. A Snapshot owns the UTF-8 bytes and hashes them with SHA-256. Each read returns a fresh copy. Call read_evidence with snapshot_id and optional result_type, product_id or evidence_ids. read_product_context requires snapshot_id and product_ids. The tool preserves frozen review excerpts, product and historical fields. Missing records return an empty list. Filter validation runs before access and foreign IDs fail. No tool accepts a path or SQL. Run pytest with -s tests/test_c3.py to capture synthetic receipts.

## Independent verification

Both Analyst and Critic must read both tools separately. The gate reconciles returned IDs against the exact snapshot, role, attempt and digest, then checks each reported metric including nulls, units, source and bounds. The gate is deliberately stricter than optional historical lookups. Run tests/test_c4.py for borrowed receipt and mismatch cases.

## Priority rule

A final alerts_1m row with at least three negatives inside the UTC half-open interval warrants inspection. Otherwise monitor, or explicitly report insufficient evidence. Rank and order value never increase priority. Display cents using Decimal. SQL supplies the aggregate figures. Keep historical paid ILS separate and show the SQL gap with the Kafka late events and B receipt. The Actor selects a scoped priority and action. The renderer binds every number and the publication check reconstructs each cited message. See tests/test_c5.py.
