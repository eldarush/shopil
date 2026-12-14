import argparse
import contextlib
import json
import sys
from pathlib import Path

from .controller import answer, safe_id
from .evidence import Snapshot


def main():
    parser = argparse.ArgumentParser(prog="crew_cli")
    commands = parser.add_subparsers(dest="command", required=True)
    cmd = commands.add_parser("answer")
    cmd.add_argument("--snapshot", type=Path, required=True)
    cmd.add_argument("--barrier", type=Path)
    ui = commands.add_parser("ui")
    ui.add_argument("--manifest", type=Path, required=True)
    ui.add_argument("--warehouse", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "ui":
        from .dashboard import build

        manifest = args.manifest.resolve(strict=True)
        warehouse = args.warehouse.resolve(strict=True)
        build(manifest, warehouse).launch(
            server_name="127.0.0.1", share=False, inbrowser=False
        )
        return 0
    path = args.snapshot.resolve(strict=True)
    snap = Snapshot(path.read_bytes())
    d = snap.data
    if (
        path.parent.name != "snapshots"
        or path.parent.parent.name != safe_id(d["run_id"])
        or path.stem != safe_id(d["snapshot_id"])
    ):
        parser.error("expected <run_id>/snapshots/<snapshot_id>.json")
    with contextlib.redirect_stdout(sys.stderr):
        reply = answer(snap, path.parent.parent, args.barrier)
    sys.stdout.buffer.write((json.dumps(reply, ensure_ascii=False) + "\n").encode())
    return int(reply["status"] == "error")


if __name__ == "__main__":
    raise SystemExit(main())
