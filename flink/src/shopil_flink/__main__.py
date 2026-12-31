"""Commands for one run. The run's folder name is its ID, and the manifest does not exist before `start`."""

import argparse
import sys
from pathlib import Path

import requests
from confluent_kafka import KafkaException

from .job import cleanup, start
from .phases import ORDER, run_phase


def main():
    parser = argparse.ArgumentParser(prog="shopil_flink", description=__doc__)
    parser.add_argument("command", choices=["start", "phase", "cleanup"])
    parser.add_argument("--manifest", type=Path, required=True, help="Absolute path of <run folder>/manifest.json")
    parser.add_argument("--phase", choices=ORDER, help="Which phase to send. Only for the phase command")
    args = parser.parse_args()
    if not args.manifest.is_absolute():
        parser.error("--manifest must be an absolute path")
    if (args.command == "phase") != bool(args.phase):
        parser.error("--phase goes with the phase command, and only with it")
    try:
        if args.phase:
            print(run_phase(args.manifest, args.phase))
        else:
            print({"start": start, "cleanup": cleanup}[args.command](args.manifest))
    except requests.ConnectionError:
        sys.exit("Flink is not running, or is still starting. Try again in a few seconds, and see flink/README.md")
    except (OSError, RuntimeError, ValueError, KafkaException) as error:
        sys.exit(f"{type(error).__name__}: {error}")


if __name__ == "__main__":
    main()
