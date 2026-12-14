# ShopIL · Hebrew operations desk

Assignment 2 retains the [A1 evidence rules](../../docs/data-contract.md), approved-only history and RTL Gradio design. The root 3.14 lock stays independent. From a Windows PowerShell terminal in Cursor at repository root, use UV 0.11.26, Python 3.13.12 and a local Ollama server with qwen3:4b-instruct.

```powershell
uv sync --directory a2/crew --locked
uv run --directory a2/crew --locked python -m crew_cli.provider
uv run --directory a2/crew --locked python -m pytest -q
```

The second command makes a real loopback structured-output request and prints runtime versions. Set SHOPIL_MODEL in the shell to change the installed model. See .env.example. No API key required. Tested lock includes CrewAI 1.15.52, Gradio 6.33.0 and Pydantic 2.12.5. The schema tests run offline. Never use the instructor's expected checks as evidence.
