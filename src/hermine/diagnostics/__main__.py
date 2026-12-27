"""Command-line entry point for HERMINE server diagnostics."""

import argparse
import json
import math
from pathlib import Path

from hermine.common.validation import valid_public_label

from .snapshot import collect_snapshot


def parse_args():
    parser = argparse.ArgumentParser(
        description="Collect server resource diagnostics."
    )

    parser.add_argument(
        "--directory",
        nargs=2,
        metavar=("LABEL", "PATH"),
        action="append",
        default=[],
    )
    parser.add_argument(
        "--sample-seconds",
        type=float,
        default=5,
    )

    args = parser.parse_args()

    if not math.isfinite(args.sample_seconds) or args.sample_seconds <= 0:
        parser.error("--sample-seconds must be positive and finite")

    directories = {}

    for label, path in args.directory:
        if not valid_public_label(label):
            parser.error("Invalid public directory label")

        if label in directories:
            parser.error("Duplicate directory label")

        directories[label] = str(Path(path).expanduser().resolve())

    args.directory = directories

    return args


def main():
    args = parse_args()
    result = collect_snapshot(args.directory, args.sample_seconds)
    print(json.dumps(result, indent=4, ensure_ascii=False, allow_nan=False))


if __name__ == "__main__":
    main()
