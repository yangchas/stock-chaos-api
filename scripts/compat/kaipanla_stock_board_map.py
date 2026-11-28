"""Backward-compatible entry point for the packaged membership updater."""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from kaipanla_plate.cli import main as package_main


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("kaipanla_stock_board_map.csv"),
        help="copy the normalized output to this CSV path after a complete refresh",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="must remain 1 so requests are sequential and respect the API rate limit",
    )
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--retries", type=int, default=4)
    args = parser.parse_args()
    if args.workers != 1:
        parser.error("--workers must be 1; concurrent Kaipanla requests are disabled")

    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    command = [
        "memberships",
        "--output-dir",
        str(output.parent),
        "--interval",
        str(args.interval),
        "--timeout",
        str(args.timeout),
        "--retries",
        str(args.retries),
    ]
    result = package_main(command)
    if result == 0:
        normalized = output.parent / "stock_board.csv"
        if normalized.resolve() != output:
            shutil.copy2(normalized, output)
    return result


if __name__ == "__main__":
    raise SystemExit(main())
