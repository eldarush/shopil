"""Only the two simulated controller cases allowed in section E3."""

import argparse
import json
from pathlib import Path
from unittest.mock import patch

from shopil_crew.controller import answer
from shopil_crew.evidence import Snapshot
from shopil_crew.runtime import run_attempt


def run(snapshot, root):
    files = {}
    for case, verdict in (("three_rejections", False), ("malformed", "true")):

        def fake(prompt, schema, value=verdict):
            if "is_acceptable" in schema["properties"]:
                return {
                    "is_acceptable": value,
                    "feedback": "Labeled controller simulation",
                }
            return {k: v["enum"][0] for k, v in schema["properties"].items()}

        folder = root / "agents" / snapshot.data["snapshot_id"]
        before = set(folder.glob("*.json"))
        with patch("shopil_crew.runtime.generate", fake):
            answer(snapshot, root, runner=lambda *a: run_attempt(*a))
        (path,) = set(folder.glob("*.json")) - before
        log = json.loads(path.read_bytes())
        expected = "rejected" if case == "three_rejections" else "error"
        if log["terminal"]["status"] != expected or log["provider"] != "simulation":
            raise RuntimeError("simulation failed")
        files[case] = path.name
    return files


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", type=Path, required=True)
    path = parser.parse_args().snapshot.resolve(strict=True)
    print(json.dumps(run(Snapshot(path.read_bytes()), path.parent.parent)))
