"""Loopback only. No external model fallback or retries."""

import json
import os
import platform
from importlib.metadata import version

import httpx

from .models import Evaluation

MODEL = os.environ.get("SHOPIL_MODEL", "qwen3:4b-instruct")


def generate(prompt: str, schema: dict) -> dict:
    with httpx.Client(timeout=120, trust_env=False) as client:
        response = client.post(
            "http://127.0.0.1:11434/api/chat",
            json={
                "model": MODEL,
                "stream": False,
                "think": False,
                "messages": [{"role": "user", "content": prompt}],
                "options": {"temperature": 0, "num_ctx": 8192, "num_predict": 1024},
                "format": schema,
            },
        )
        body = response.raise_for_status().json()
    if body.get("done_reason") != "stop":
        raise ValueError("incomplete model output")
    return json.loads(body["message"]["content"])


if __name__ == "__main__":
    reply = Evaluation.model_validate(
        generate(
            "Evaluate 2+2=4. Give brief feedback and is_acceptable.",
            Evaluation.model_json_schema(),
        )
    )
    print(
        json.dumps(
            {
                "python": platform.python_version(),
                **{p: version(p) for p in ("crewai", "gradio", "pydantic", "httpx")},
                "model": MODEL,
                "reply": reply.model_dump(),
            }
        )
    )
    if not reply.is_acceptable:
        raise SystemExit("provider smoke failed")
