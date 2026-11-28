"""Command-line entry point for the kaipanla-plate-data package."""

from __future__ import annotations

import argparse
import re
from datetime import datetime
from pathlib import Path

from .sync import run_sync


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="kaipanla-sync",
        description="Collect Kaipanla board, historical tick, and APK live quote data.",
    )
    parser.add_argument(
        "dataset",
        choices=(
            "all", "boards", "hierarchy", "memberships", "stock-boards", "stock-detail",
            "stock-tick-history", "stock-tick-page", "realtime-stocks", "realtime-watch",
            "auction-watch", "limit-up-watch", "auction-history",
        ),
        help="dataset; auction-watch subscribes to APK command 2103 打板竞价 (default sort: 涨停委买额)",
    )
    parser.add_argument(
        "stock_code", nargs="?",
        help="stock ID for stock-boards, stock-detail, stock-tick-history, or stock-tick-page",
    )
    parser.add_argument(
        "--workspace-root",
        type=Path,
        default=Path.cwd(),
        help="project directory for data/kaipanla outputs (defaults to the current directory)",
    )
    parser.add_argument(
        "--analysis-dir",
        type=Path,
        help="optional override for the packaged guest challenge runtime directory",
    )
    parser.add_argument("--output-dir", type=Path, help="override the dataset CSV, raw JSON, and manifest directory")
    parser.add_argument("--raw-dir", type=Path, help="raw Kaipanla responses and resumable checkpoints")
    parser.add_argument("--snapshots-dir", type=Path, help="timestamped output snapshots")
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="minimum seconds between HTTP request starts; minimum allowed is 1.0",
    )
    parser.add_argument("--timeout", type=float, default=30.0, help="HTTP/socket timeout seconds")
    parser.add_argument(
        "--quota-type", type=int, default=0,
        help="APK command 3004 serverType of the metric used to sort",
    )
    parser.add_argument(
        "--auction-order-type", type=int, default=18,
        help="APK command 2103 metric code; 18 is 涨停委买额",
    )
    parser.add_argument(
        "--sort-type", type=int, choices=(0, 1), default=1,
        help="sort direction: 0 ascending/up arrow, 1 descending/down arrow",
    )
    parser.add_argument("--limit-type", type=int, default=0, help="APK command 3004 list filter type")
    parser.add_argument("--start", type=int, default=0, help="zero-based page offset for live stock lists")
    parser.add_argument("--count", type=int, default=30, help="page size for live stock lists")
    parser.add_argument("--kline-period", type=int, default=1,
                        help="APK single-stock K-line period code (default: 1)")
    parser.add_argument("--kline-count", type=int, default=120,
                        help="historical K-line rows loaded with stock-detail (default: 120)")
    parser.add_argument("--tick-date", help="交易日 for stock-tick-history (YYYYMMDD or YYYY-MM-DD)")
    parser.add_argument("--tick-start-time", help="inclusive local start filter, HH:MM or HH:MM:SS")
    parser.add_argument("--tick-end-time", help="exclusive local end filter, HH:MM or HH:MM:SS")
    parser.add_argument("--tick-index", type=int, default=-1,
                        help="APK FenBi2 page Index for stock-tick-page; -1 requests initial page")
    parser.add_argument("--tick-count", type=int, default=25,
                        help="APK FenBi2 page size (default: 25)")
    parser.add_argument("--tick-type", type=int, default=0,
                        help="APK FenBi2 Type value for indexed pages (default: 0)")
    parser.add_argument("--cx-type", type=int, default=0, help="APK live-list cxType filter")
    parser.add_argument("--st-type", type=int, default=0, help="APK live-list stType filter")
    parser.add_argument("--zb-type", type=int, default=0, help="APK live-list zbType filter")
    parser.add_argument("--cyb-type", type=int, default=0, help="APK live-list cybType filter")
    parser.add_argument("--kcb-type", type=int, default=0, help="APK live-list kcbType filter")
    parser.add_argument("--bjs-type", type=int, default=1, help="APK command 3004 bjsType filter")
    parser.add_argument("--index-type", default="", help="optional APK command 3004 index type")
    parser.add_argument(
        "--duration", type=float, default=5.0,
        help="seconds to keep a live subscription open; CSV files update during capture (default: 5)",
    )
    parser.add_argument(
        "--watch-config", type=Path,
        help="JSON config for realtime-watch; defaults to the four bundled 个股 ranking views",
    )
    parser.add_argument(
        "--ladder-config", type=Path,
        help="JSON config for limit-up-watch; defaults to the five bundled 连板梯队 views",
    )
    parser.add_argument("--retries", type=int, default=4, help="retries after a failed HTTP request")
    parser.add_argument("--days", type=int, default=30, help="number of recent trading days for auction-history")
    parser.add_argument("--to-date", help="auction-history end date (YYYY-MM-DD or YYYYMMDD; defaults to today)")
    parser.add_argument("--range-start", default="0925", help="auction-history interval start (default: 0925)")
    parser.add_argument("--range-end", default="0930", help="auction-history interval end (default: 0930)")
    parser.add_argument(
        "--history-metric", choices=("main-net", "two-minute-turnover", "turnover"), default="main-net",
        help="historical ranking sort metric; returned rows include interval turnover, 2-minute turnover and main net",
    )
    parser.add_argument("--history-ratio", type=int, default=4, help="APK historical list ratio/limit type (default: 4)")
    parser.add_argument("--page-size", type=int, default=2000, help="historical ranking page size (maximum 2000)")
    parser.add_argument(
        "--restart-memberships",
        action="store_true",
        help="discard today's membership checkpoint and start the complete board pass again",
    )
    parser.add_argument("--no-snapshot", action="store_true", help="do not copy latest outputs to snapshots/")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.interval < 1.0:
        parser.error("--interval must be at least 1.0 second to protect the Kaipanla API")
    if args.timeout <= 0 or args.retries < 0:
        parser.error("--timeout must be positive and --retries cannot be negative")
    if args.dataset in ("realtime-stocks", "auction-watch"):
        if args.count < 1 or args.start < 0 or args.duration < 0:
            parser.error("live stock lists require --count >= 1, --start >= 0 and --duration >= 0")
    if args.dataset == "auction-watch" and args.auction_order_type < 0:
        parser.error("auction-watch requires --auction-order-type >= 0")
    if args.dataset == "realtime-watch" and args.duration < 0:
        parser.error("realtime-watch requires --duration >= 0")
    if args.dataset == "limit-up-watch" and args.duration < 0:
        parser.error("limit-up-watch requires --duration >= 0")
    if args.dataset == "auction-history":
        if args.days < 1 or args.page_size < 1 or args.page_size > 2000:
            parser.error("auction-history requires --days >= 1 and --page-size between 1 and 2000")
        if args.to_date and not re.fullmatch(r"\d{4}-?\d{2}-?\d{2}", args.to_date.strip()):
            parser.error("--to-date must use YYYY-MM-DD or YYYYMMDD")
        if args.to_date:
            try:
                datetime.strptime(args.to_date.strip().replace("-", ""), "%Y%m%d")
            except ValueError:
                parser.error("--to-date is not a valid calendar date")
        for value in (args.range_start, args.range_end):
            normalized = value.replace(":", "")
            if len(normalized) != 4 or not normalized.isdigit():
                parser.error("auction-history times must use HH:MM or HHMM")
            hour, minute = int(normalized[:2]), int(normalized[2:])
            if hour > 23 or minute > 59:
                parser.error("auction-history times must be valid HH:MM values")
        if int(args.range_start.replace(":", "")) >= int(args.range_end.replace(":", "")):
            parser.error("--range-start must be earlier than --range-end")
    if args.dataset == "stock-tick-history":
        if not args.tick_date or not re.fullmatch(r"\d{4}-?\d{2}-?\d{2}", args.tick_date.strip()):
            parser.error("stock-tick-history requires --tick-date in YYYY-MM-DD or YYYYMMDD format")
        try:
            datetime.strptime(args.tick_date.strip().replace("-", ""), "%Y%m%d")
        except ValueError:
            parser.error("--tick-date is not a valid calendar date")
        if (args.tick_start_time is None) != (args.tick_end_time is None):
            parser.error("--tick-start-time and --tick-end-time must be supplied together")
        if args.tick_start_time is not None:
            start_seconds = _tick_time_seconds(args.tick_start_time, "--tick-start-time", parser)
            end_seconds = _tick_time_seconds(args.tick_end_time, "--tick-end-time", parser)
            if start_seconds >= end_seconds:
                parser.error("--tick-start-time must be earlier than --tick-end-time")
    if args.dataset == "stock-tick-page":
        if args.tick_count < 1 or args.tick_index < -1 or args.tick_type < 0:
            parser.error("stock-tick-page requires --tick-count >= 1, --tick-index >= -1, --tick-type >= 0")
    if args.dataset in ("stock-boards", "stock-detail", "stock-tick-history", "stock-tick-page"):
        if not args.stock_code:
            examples = {
                "stock-boards": "stock-boards 000001",
                "stock-detail": "stock-detail 600519",
                "stock-tick-history": "stock-tick-history 600000 --tick-date 20261127",
                "stock-tick-page": "stock-tick-page 600000",
            }
            parser.error(f"{args.dataset} requires a stock ID, for example: {examples[args.dataset]}")
        if not re.fullmatch(r"[0-9A-Za-z._-]{1,24}", args.stock_code):
            parser.error("stock ID may contain only letters, digits, dot, underscore, and hyphen")
        if args.dataset == "stock-detail" and (args.kline_period < 1 or args.kline_count < 1 or args.duration < 0):
            parser.error("stock-detail requires positive K-line period/count and duration >= 0")
    elif args.stock_code:
        parser.error("a stock ID is accepted only with stock-boards, stock-detail, or stock-tick datasets")
    return run_sync(args)


def _tick_time_seconds(value: str, option: str, parser: argparse.ArgumentParser) -> int:
    text = value.strip()
    if re.fullmatch(r"\d{2}:\d{2}", text):
        hour, minute = (int(part) for part in text.split(":"))
        second = 0
    elif re.fullmatch(r"\d{2}:\d{2}:\d{2}", text):
        hour, minute, second = (int(part) for part in text.split(":"))
    elif re.fullmatch(r"\d{4}", text):
        hour, minute, second = int(text[:2]), int(text[2:]), 0
    elif re.fullmatch(r"\d{6}", text):
        hour, minute, second = int(text[:2]), int(text[2:4]), int(text[4:])
    else:
        parser.error(f"{option} must use HH:MM, HH:MM:SS, HHMM, or HHMMSS")
    if hour > 23 or minute > 59 or second > 59:
        parser.error(f"{option} is not a valid 24-hour time")
    return hour * 3600 + minute * 60 + second

