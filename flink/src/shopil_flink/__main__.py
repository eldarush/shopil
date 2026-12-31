"""Commands for one run. The run's folder name is its ID, and the manifest does not exist before `start`."""

import argparse
import sys
from pathlib import Path

import requests

from .job import cleanup, start


def main():
    parser = argparse.ArgumentParser(prog="shopil_flink", description=__doc__)
    parser.add_argument("command", choices=["start", "cleanup"])
    parser.add_argument("--manifest", type=Path, required=True, help="Absolute path of <run folder>/manifest.json")
    args = parser.parse_args()
    if not args.manifest.is_absolute():
        parser.error("--manifest must be an absolute path")
    try:
        print({"start": start, "cleanup": cleanup}[args.command](args.manifest))
    except requests.ConnectionError:
        sys.exit("Flink is not running, or is still starting. Try again in a few seconds, and see flink/README.md")
    except (OSError, RuntimeError, ValueError) as error:
        sys.exit(f"{type(error).__name__}: {error}")


if __name__ == "__main__":
    main()
