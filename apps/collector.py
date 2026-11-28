"""Compose the pip subscription core with the file publisher application."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
import sys
import threading

from kaipanla_plate.core import SubscriptionPlan, SubscriptionService

try:
    from .file_publisher import FilePublisher
except ImportError:  # Direct invocation: python apps/collector.py
    from file_publisher import FilePublisher


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="kaipanla-collector",
        description="Run configured Kaipanla feeds and publish read-only file snapshots.",
    )
    parser.add_argument("--config", type=Path, required=True, help="subscription plan JSON")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path.cwd() / "data" / "kaipanla" / "published",
        help="file publisher output directory",
    )
    parser.add_argument("--analysis-dir", type=Path, help="optional APK protocol runtime override")
    parser.add_argument("--session-duration", type=float, default=21_600,
                        help="seconds per socket session before a clean resubscribe")
    parser.add_argument("--timeout", type=float, default=30, help="socket session timeout seconds")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = json.loads(args.config.read_text(encoding="utf-8"))
        if not isinstance(config, dict):
            raise ValueError("subscription config root must be an object")
        plan = SubscriptionPlan.from_mapping(config)
        service = SubscriptionService(
            plan,
            analysis_dir=args.analysis_dir,
            session_duration_seconds=args.session_duration,
            timeout_seconds=args.timeout,
        )
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        print(f"invalid collector configuration: {exc}", file=sys.stderr)
        return 2

    publisher = FilePublisher(args.output_dir, service)
    print(
        f"starting {len(plan.subscriptions)} feeds; "
        f"requested list rows={sum(spec.requested_rows for spec in plan.subscriptions)}; "
        f"output={args.output_dir.resolve()}",
        flush=True,
    )

    def request_shutdown(signum: int, _frame: object) -> None:
        raise KeyboardInterrupt(f"received signal {signum}")

    signal.signal(signal.SIGTERM, request_shutdown)
    try:
        service.start()
        publisher.consume()
    except KeyboardInterrupt:
        print("stopping subscriptions and flushing current files", flush=True)
        stopper = threading.Thread(target=service.stop, name="kaipanla-stop", daemon=True)
        stopper.start()
        publisher.consume()
        stopper.join()
    finally:
        service.stop()
        publisher.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
