"""Check historical FenBi2 availability for a reproducible stock sample.

This probe records response metadata only; it does not write the returned tick
rows. Requests are serialized through KaipanlaClient's minimum-interval pacer.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import re
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = PROJECT_ROOT / "src"
if SOURCE_DIR.is_dir() and str(SOURCE_DIR) not in sys.path:
    sys.path.insert(0, str(SOURCE_DIR))
DEFAULT_UNIVERSE = PROJECT_ROOT / "data" / "kaipanla" / "historical_auction_net_30td_to_20261127" / "historical_auction_net.csv"
DEFAULT_DAYS = ("20251128", "20260528")
SHANGHAI = timezone(timedelta(hours=8))
RESULT_COLUMNS = (
    "个股代码",
    "请求日期",
    "响应日期",
    "结果",
    "errcode",
    "服务端Count",
    "响应行数",
    "首条时间",
    "末条时间",
    "请求时间",
    "错误信息",
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--codes-file", type=Path, default=DEFAULT_UNIVERSE,
                        help="CSV with 个股代码 column; defaults to the local recent all-stock ranking")
    parser.add_argument("--sample-size", type=int, default=50,
                        help="number of unique stocks checked on each date (default: 50)")
    parser.add_argument("--days", nargs="+", default=list(DEFAULT_DAYS),
                        help="交易日 YYYYMMDD values; defaults to roughly one year and half a year ago")
    parser.add_argument("--seed", type=int, default=20261128,
                        help="deterministic random sample seed")
    parser.add_argument("--interval", type=float, default=2.0,
                        help="minimum seconds between requests; must be at least 1")
    parser.add_argument("--timeout", type=float, default=20.0)
    parser.add_argument("--output-dir", type=Path,
                        default=PROJECT_ROOT / "data" / "kaipanla" / "tick_history_coverage_20261128")
    parser.add_argument("--progress-every", type=int, default=10)
    args = parser.parse_args(argv)
    if args.sample_size < 1:
        parser.error("--sample-size must be positive")
    if args.interval < 1.0:
        parser.error("--interval must be at least 1 second")
    if args.timeout <= 0 or args.progress_every < 1:
        parser.error("--timeout and --progress-every must be positive")
    for day in args.days:
        if not re.fullmatch(r"\d{8}", day):
            parser.error(f"invalid day {day!r}; use YYYYMMDD")
        try:
            datetime.strptime(day, "%Y%m%d")
        except ValueError:
            parser.error(f"invalid calendar date {day!r}")

    try:
        codes = _sample_codes(args.codes_file, args.sample_size, args.seed)
    except Exception as exc:
        print(f"股票样本准备失败：{exc}", file=sys.stderr, flush=True)
        return 2

    from kaipanla_plate.client import APIResponseError, KaipanlaClient

    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    sample_path = output_dir / "sample_codes.csv"
    results_path = output_dir / "tick_history_coverage.csv"
    progress_path = output_dir / "tick_history_coverage.jsonl"
    summary_path = output_dir / "manifest.json"
    _write_sample(sample_path, codes)

    client = KaipanlaClient(interval=args.interval, timeout=args.timeout, retries=0)
    results: list[dict[str, Any]] = []
    totals: Counter[str] = Counter()
    total_requests = len(codes) * len(args.days)
    started_at = datetime.now(SHANGHAI).isoformat(timespec="seconds")
    with progress_path.open("w", encoding="utf-8", newline="\n") as progress_stream:
        for stock_index, stock_id in enumerate(codes, start=1):
            for day in args.days:
                row = _check_one(
                    client=client,
                    APIResponseError=APIResponseError,
                    stock_id=stock_id,
                    day=day,
                )
                results.append(row)
                totals[f"{day}:{row['结果']}"] += 1
                progress_stream.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                progress_stream.flush()
                checked = len(results)
                if checked % args.progress_every == 0 or checked == total_requests:
                    print(
                        f"tick coverage {checked}/{total_requests}："
                        f"{day} {stock_id}={row['结果']} count={row['服务端Count']}",
                        flush=True,
                    )
    _write_results(results_path, results)

    summary = {
        "source": "Kaipanla APK HTTP StockL2History/GetStockFenBi2",
        "started_at": started_at,
        "finished_at": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
        "dates": list(args.days),
        "sample_size_per_date": len(codes),
        "total_requests": client.request_count,
        "request_interval_seconds": args.interval,
        "retry_count": 0,
        "sample_seed": args.seed,
        "universe_file": str(args.codes_file.resolve()),
        "sample_codes_file": sample_path.name,
        "results_file": results_path.name,
        "progress_file": progress_path.name,
        "counts_by_day_and_result": dict(sorted(totals.items())),
        "note": "Metadata-only probe; tick rows were not persisted. Each date is requested independently per stock.",
    }
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"结果：{results_path}\n汇总：{summary_path}", flush=True)
    return 0


def _sample_codes(path: Path, sample_size: int, seed: int) -> list[str]:
    codes: set[str] = set()
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or "个股代码" not in reader.fieldnames:
            raise ValueError(f"CSV has no 个股代码 column: {path}")
        for row in reader:
            code = str(row.get("个股代码", "")).strip()
            if re.fullmatch(r"\d{6}", code):
                codes.add(code)
    available = sorted(codes)
    if len(available) < sample_size:
        raise ValueError(f"only {len(available)} unique six-digit codes in {path}; need {sample_size}")
    return sorted(random.Random(seed).sample(available, sample_size))


def _check_one(*, client: Any, APIResponseError: type[Exception], stock_id: str, day: str) -> dict[str, Any]:
    checked_at = datetime.now(SHANGHAI).isoformat(timespec="seconds")
    try:
        payload = client.fetch_historical_stock_tick_payload(stock_id, day)
        raw_rows = payload.get("fb", [])
        count_value = payload.get("Count", 0)
        try:
            server_count = int(count_value or 0)
        except (TypeError, ValueError):
            server_count = -1
        rows = raw_rows if isinstance(raw_rows, list) else []
        return {
            "个股代码": stock_id,
            "请求日期": day,
            "响应日期": str(payload.get("Day", "")),
            "结果": "有数据" if server_count > 0 and rows else "空数据",
            "errcode": str(payload.get("errcode", "0")),
            "服务端Count": server_count,
            "响应行数": len(rows),
            "首条时间": _row_time(rows[0]) if rows else "",
            "末条时间": _row_time(rows[-1]) if rows else "",
            "请求时间": checked_at,
            "错误信息": "",
        }
    except APIResponseError as exc:
        return _error_row(stock_id, day, checked_at, str(getattr(exc, "errcode", "")), "应用错误")
    except Exception as exc:
        return _error_row(stock_id, day, checked_at, "", f"请求异常: {exc}")


def _error_row(stock_id: str, day: str, checked_at: str, errcode: str, message: str) -> dict[str, Any]:
    return {
        "个股代码": stock_id,
        "请求日期": day,
        "响应日期": "",
        "结果": "接口错误" if errcode else "请求异常",
        "errcode": errcode,
        "服务端Count": 0,
        "响应行数": 0,
        "首条时间": "",
        "末条时间": "",
        "请求时间": checked_at,
        "错误信息": message,
    }


def _row_time(row: Any) -> str:
    return str(row[0]) if isinstance(row, list) and row else ""


def _write_sample(path: Path, codes: list[str]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["个股代码"])
        writer.writerows((code,) for code in codes)


def _write_results(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=RESULT_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    raise SystemExit(main())
