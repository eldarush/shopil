# ShopIL

ShopIL is a Hebrew business assistant for two AI Systems Engineering assignments. Both use the same DuckDB product mart, a frozen set of evidence for each question and a limit of three attempts. Only approved answers enter the conversation.

| Workflow | How to start | Evidence |
|---|---|---|
| Assignment 1 · batch, live streaming and chat | Run the [bundled demo](#run-assignment-1-from-the-bundled-inputs) below. | [Batch and streaming contract](docs/data-contract.md) |
| Assignment 2 · Kafka, Flink SQL and sequential CrewAI | Run the [Crew tests and model check](crew/README.md). Live questions also require the Flink job and the evidence consumer. | [Shared interface](docs/flink-evidence.md) and [release audit](docs/crew-audit.md) |

Assignment 2 extends the existing project. Its Crew uses a separate Python 3.13.12 lock like [streaming](streaming/README.md). From the repository root, run `uv run --directory crew --locked python -m pytest -q` for the offline suite. The [integration audit](integration/audit_run.py) checks a completed run under `Output/<run_id>`. A passing test suite alone does not establish a successful live run.

## Run Assignment 1 from the bundled inputs

Install Git, uv, Python 3.14.10 and 3.13.12, and Ollama. Start Ollama, then install the model used for the assignment:

```text
ollama pull qwen3:8b
uv run --locked python -m integration.demo --demonstrate-backpressure
```

Run these from the repository root or the ZIP's `source/` directory. The demo prepares the pinned Batch warehouse in a dedicated locked environment and starts the producer in the isolated Python 3.13.12 environment. Gradio runs in the root Python 3.14.10 environment at http://127.0.0.1:7860. Watch the terminal for live counters. Add `--mode microbatch` to run collection by size and timer. Ctrl+C drains admitted deliveries.

Try **מה ההכנסה מההזמנות ששולמו?**, **ומה לגבי מוצר 5?**, **מהן עלויות המשלוח?** or **כמה אירועי הזמנה נקלטו בחלון הפתוח האחרון?**. Historical queries with an overlapping date range report the observed subset and label the coverage. Dates in the citation are start-inclusive and end-exclusive.

```text
uv run --locked --group batch python -m pytest -q
uv run --directory streaming --locked python -m pytest -q
uv run --locked --group batch python -m integration.smoke
uv run --locked --group batch python -m integration.verify_batch --lab-dir course_inputs --etl-python .venv/Scripts/python.exe --output runs/batch-check
uv run --directory streaming --locked python experiments/course_parity.py
```

On macOS and Linux use `.venv/bin/python` for the Batch command. Choose a fresh output directory for each verification. For the real-model experiments, use the `course/warehouse.duckdb` created in the demo session and a fresh output path:

```text
uv run --locked --group batch python -m experiments.ollama_assignment correction --warehouse WAREHOUSE --output runs/correction
uv run --locked --group batch python -m experiments.ollama_assignment concurrent --warehouse WAREHOUSE --output runs/concurrent
uv run --locked --group batch python -m experiments.ollama_assignment conversation --warehouse WAREHOUSE --output runs/conversation
uv run --locked --group batch python -m experiments.rejection_limit --warehouse WAREHOUSE --output runs/three-rejections.json
```

The ETL course input hashes and attribution are in `course_inputs/course-manifest.json`. [Streaming attribution and local parity instructions](streaming/SOURCES.md). The sections below document standalone setup and alternate Actor modes.

## 1. Install and prepare the runtimes

Install Git, [uv](https://docs.astral.sh/uv/getting-started/installation/), and the two pinned interpreters: [Python 3.14.10](https://www.python.org/downloads/release/python-31410/) for the application/ETL and [Python 3.13.12](https://www.python.org/downloads/release/python-31312/) for the isolated course streaming runtime. Use the official installer for your operating system. On Linux, use your distribution or the official release source if the exact version is unavailable as a binary.

Alternatively, `uv python install 3.14.10 3.13.12` can install the interpreters when both builds are in its catalog. That catalog is [frozen per uv release](https://docs.astral.sh/uv/concepts/python-versions/#installing-a-python-version): uv 0.11.26 could not download 3.14.10 during validation. If you see `No download found`, update uv through its original installation method or use the Python.org installers above. An already installed interpreter does not make an unavailable uv download succeed; use `uv python find` to verify discovery instead.

Run these commands in PowerShell on Windows or a terminal on macOS/Linux. Both discovery commands must succeed before continuing:

```text
git clone https://github.com/eldarush/shopil.git
cd shopil
uv python find --system 3.14.10
uv python find --project streaming --system 3.13.12
uv sync --locked
uv sync --project streaming --locked
uv run --locked python -m integration.smoke
```

If you started from the submission ZIP, run these commands inside its source/ folder and skip the clone and cd lines. Run all remaining commands from this source root. Check that each command succeeds before continuing. This is a checkout-based application: the root is not a pip-installable library or wheel. `uv sync` installs its locked dependencies, and `python -m ...` runs the source from this directory. The streaming subproject is separately installable. The application uses Python **3.14.10** and the course streaming package uses isolated Python **3.13.12**. The smoke test exercises both streaming modes using temporary databases; it needs no model service.

Prepare the pinned course checkout and a third environment for ETL. Use unused sibling paths on first setup; if they already exist, verify their contents and revision before reusing them.

```text
git clone https://github.com/paulavrahami/etl-course-demo.git ../etl-course-demo
git -C ../etl-course-demo checkout --detach 6788526695bbb20ac40f46a947413fff3545b86a
uv venv --python 3.14.10 ../.venv-shopil-etl
```

Windows PowerShell:

```powershell
uv pip install --python ../.venv-shopil-etl/Scripts/python.exe -r etl/requirements.txt
$etlPython = (Resolve-Path '../.venv-shopil-etl/Scripts/python.exe').Path
```

macOS/Linux:

```sh
uv pip install --python ../.venv-shopil-etl/bin/python -r etl/requirements.txt
etlPython="$(cd ../.venv-shopil-etl && pwd)/bin/python"
```

The ETL requirements pin `dlt[duckdb]==1.32.0`, `duckdb==1.5.6`, `dbt-core==1.12.7` and `dbt-duckdb==1.11.1`. Keep these environments separate; no shell activation is required. The `$etlPython` variable below works in either shell after the corresponding setup block; set it again in a new terminal.

## 2. Prepare all historical data

One command runs offline base ingestion, reviews replacement, all dbt models/tests, the baseline checker, course checks 1–3 and the exact-row reviews checker:

```text
uv run --locked python -m integration.batch --lab-dir ../etl-course-demo --etl-python "$etlPython" --run-dir runs/batch-1
```

The warehouse is `../etl-course-demo/warehouse.duckdb`. Each new run directory contains an exported pinned course dbt project, the authored model overlays, and dbt logs/results. Existing course model files remain untouched. For an idempotence check, rerun with `--run-dir runs/batch-2`, preserving the same warehouse and dlt state. Existing run directories are never overwritten. The command stops on failure; let it finish and release DuckDB before starting chat.

Reference results: **600 raw orders → 549 valid orders; 402 paid orders totaling ILS 97,210.10; 310 raw reviews → 304 valid ratings → 298 nonempty texts → 289 deduplicated reviews; eight product rows**. Paid orders and reviews are aggregated separately to avoid multiplying revenue through joins. The course relationship test intentionally warns about 19 orders without matching customers; the fact model excludes them. [ETL details and source attribution](etl/README.md).

## 3. Provide a local model

Install and start stable **Ollama 0.13.0 or newer** using its [official setup instructions](https://docs.ollama.com/quickstart). Select and download a local model capable of Hebrew and structured JSON using Ollama itself. `ollama list` shows installed model names; replace `YOUR_INSTALLED_MODEL` below with one of them. The default endpoint is `http://127.0.0.1:11434`; if the desktop app is not serving it, start `ollama serve` in another terminal.

ShopIL uses the local [Ollama chat API](https://docs.ollama.com/api/chat), accepts only loopback endpoints, and requires no API key. It does not install Ollama, download models or substitute mock answers. Requests use a 16,384-token context, a 4,096-token generation cap (including any reasoning), and a 240-second request deadline. Sampling and thinking settings come from the installed model: forcing greedy decoding can degrade small reasoners and cause repetition ([Qwen guidance](https://huggingface.co/Qwen/Qwen3-1.7B)). The transport verifies the server version and rejects context overflow, truncated output, tool calls and malformed evaluations. Errors are audited and do not publish an unapproved answer. Choose a model that fits your machine and verify its Hebrew answers against the displayed sources; a schema-valid Critic approval alone is not evidence that the answer is correct.

For a model supporting [thinking controls](https://docs.ollama.com/capabilities/thinking), add `--no-thinking` or `--thinking` to either chat or the coordinated launcher. Without either flag, the installed model's default is preserved. Disabling thinking can avoid exhausting the generation cap, but does not guarantee factual accuracy. Sampling defaults remain unchanged in both modes.

## 4. Run streaming and chat separately

After Batch preparation, start either continuous streaming mode in its own terminal:

```text
uv run --project streaming --locked python -X utf8 -m shopil_streaming.managed --db runs/stream-live.db --mode live
```

Or use microbatch collection:

```text
uv run --project streaming --locked python -X utf8 -m shopil_streaming.managed --db runs/stream-microbatch.db --mode microbatch
```

Keep the chosen process running. Console output shows produced/consumed counts, queue depth, checkpoint and watermark. Press Enter or Ctrl+C in that terminal to stop admission and drain queued records; stdin EOF also requests shutdown. Normal shutdown does not finalize business windows, so the database remains resumable. Use separate database paths when comparing modes. [Streaming experiments](streaming/README.md).

In a second terminal at the repository root, launch chat against the matching stream database:

```text
uv run --locked python -m chat --warehouse ../etl-course-demo/warehouse.duckdb --stream-db runs/stream-live.db --history-start 2026-01-01 --history-end 2027-01-01 --model YOUR_INSTALLED_MODEL
```

For microbatch, change `--stream-db` to `runs/stream-microbatch.db`. Open **http://127.0.0.1:7860**. Ctrl+C closes this standalone chat server; stop the separately launched stream in its own terminal. `--managed` makes chat accept newline/EOF for use by the supervisor.

## 5. Or run the coordinated stack

With the environments, course checkout and Ollama service ready, this command performs Batch preparation, starts the stream, waits for a newly committed checkpoint, and launches chat:

```text
uv run --locked python -m integration.run --lab-dir ../etl-course-demo --etl-python "$etlPython" --batch-run-dir runs/batch-stack-1 --warehouse ../etl-course-demo/warehouse.duckdb --stream-db runs/stream-stack.db --history-start 2026-01-01 --history-end 2027-01-01 --model YOUR_INSTALLED_MODEL --mode live
```

Use `--mode microbatch` for the other runner and a distinct stream path for comparisons. Choose a new `--batch-run-dir` each invocation. The warehouse must be `warehouse.duckdb` inside `--lab-dir`. This workflow replaces the separately launched processes above; do not run two writers against the same stream database.

Ctrl+C in the supervisor closes chat and drains the stream. Enter controls a managed component directly, not the supervisor's own stdin. Forced termination or a failed component is reported as an error, not a successful drain. Batch does not run concurrently with chat's historical reads. [Lifecycle details](integration/README.md).

For terminals that terminate the whole process tree on Ctrl+C, add `--stop-file runs/stop-session-1.request` to the coordinated command. The file must initially be absent. Create it from another terminal (`New-Item runs/stop-session-1.request -ItemType File` in PowerShell) to close chat and drain streaming cooperatively. A request during Batch waits for Batch to finish before stopping; it does not interrupt warehouse writes. Use a new stop path for each session and wait for the launch command to exit successfully.

Chat stops accepting questions during shutdown and waits up to ten seconds for active questions to record a cancellation/error terminal event. The interrupted attempt and its terminal event share one durable append before closing the server. A terminal publication already in progress finishes before shutdown takes ownership; its audit and reply are serialized with shutdown. The deadline includes waiting for that publication, and a failed audit or shutdown deadline makes the process fail. A failed or blank question leaves the last approved answer's source and snapshot fields unchanged.

## Evidence scope and configuration

The default chat recognizes Hebrew paraphrases for paid revenue, paid-order count, historical review count, average rating, negative-review count and the product with the most negative reviews. A product ID can appear in a question or an approved follow-up. Historical questions use the configured half-open default range; specify a year or a date span such as **בין 2026-07-01 ל-2026-08-01** to override it. The first date is included and the second excluded.

The question scope selects the predefined read-only query and its parameters before capture. Streaming questions select the most recent matching open or closed event-time window for order-event counts or amounts, product negative-review counts, or the trigger count of a product alert. Every stream read carries its committed checkpoint and watermark. Historical paid amounts and stream event amounts stay separate.

The default Actor writes the Hebrew answer and supplies its citation in a structured response. The Critic sees both and may request corrections to either. Only the Critic's verdict decides whether the draft is approved or revised. Its feedback is sent back unchanged. The deterministic check is recorded separately for audit. Known zero, NULL average, missing row and unsupported scope are distinct. Older modes remain available via --standard, --structured or --hybrid. [Evidence contract](docs/data-contract.md).

CLI options override environment defaults: `--warehouse`, `--history-start`, `--history-end`, `--model`, `--stream-db`, `--ollama-url`, and `--audit-dir`. `.env.example` lists their corresponding `SHOPIL_*` variables. **The file is not loaded automatically**: set variables in your shell, or use the explicit flags above. For example:

```powershell
# PowerShell
$env:SHOPIL_MODEL = 'YOUR_INSTALLED_MODEL'
```

```sh
# macOS/Linux
export SHOPIL_MODEL='YOUR_INSTALLED_MODEL'
```

`--port` (default 7860) is a CLI-only option. The legacy modes accept `--latest-windows` (default 3). Audit JSONL files default to `runs/audit`, one per question, containing the frozen evidence, drafts, Critic feedback and terminal result. UI history contains only approved turns. Keep audits, credentials, databases and environments out of Git.

## Tests and validation

Run the [assignment experiments](experiments/README.md#ollama-assignment-experiments) against the tested local Ollama model. They record the real correction, streamed update during an active model call, and independent conversation examples.

```text
uv run --locked python -m pytest -q
uv run --directory streaming --locked python -m pytest -q
uv run --locked python -m integration.smoke
```

CI runs application tests, streaming tests, smoke checks and complete Batch preparation twice on Windows, macOS and Linux; inspect the current PR checks for their actual status. The macOS job uses the standard `macos-26-intel` runner after hosted ARM capacity failures, retaining its existing required check name. The verified Batch fixture produces eight models, 25 passing data tests, the one expected relationship warning and zero errors; all 14 course checks pass. Independent product metrics and revenue remain identical across reruns.

Server tests use explicitly scripted models and HTTP contract tests use mocked transport. They do not establish that a real Ollama endpoint is installed or functioning. The separate [teaching experiments](experiments/README.md) document real Actor/Critic correction and manual SQL comparisons; they are not a fallback backend for the application.

The submission ZIP includes an architecture report under evidence/ that explains loading policies, event-time processing, transaction and snapshot boundaries, Actor/Critic feedback, and verified results with their limits. The PDF contains a short explanation, an experiment results table and an architecture diagram.

Use the README at the root of the submission ZIP to locate the required logs, screenshots and report, then package them with an exact committed source revision. Review the evidence and its real-model limitations before submission; the packaging command only checks files and hashes and does not upload anything.

## Project layout

`etl/` contains loaders/models, `streaming/` event processing, `data_access/` read-only queries/evidence types, `chat/` the interface and Actor/Critic, and `integration/` startup supervision. Course starter attribution and deterministic inputs remain tracked; generated run artifacts stay ignored. Instructor solutions are excluded from independent work.
