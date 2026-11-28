"""Download paged all-stock historical interval ranking data."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .client import APIResponseError, HISTORY_URL, KaipanlaClient
from .schema import (
    HISTORICAL_AUCTION_NET_COLUMNS,
    SCHEMA_VERSION,
    read_json,
    write_csv,
    write_json,
)


SHANGHAI = timezone(timedelta(hours=8))
METRIC_TYPES = {"main-net": 1, "two-minute-turnover": 2, "turnover": 8}
FIELD_POSITIONS = {
    "code": 0,
    "name": 1,
    "plate": 4,
    "change": 6,
    "turnover": 7,
    "two_minute_turnover": 55,
    "main_buy": 11,
    "main_sell": 12,
    "main_net": 13,
}


def run_auction_history(args: Any) -> int:
    """Fetch recent trading dates and write a normalized interval CSV."""
    workspace = Path(args.workspace_root).resolve()
    output_dir = Path(args.output_dir or workspace / "data" / "kaipanla" / "latest").resolve()
    raw_dir = Path(args.raw_dir or workspace / "data" / "kaipanla" / "raw").resolve()
    snapshots_dir = Path(args.snapshots_dir or workspace / "data" / "kaipanla" / "snapshots").resolve()
    now = datetime.now(SHANGHAI)
    generated_at = now.isoformat(timespec="seconds")
    end_date = _parse_date(args.to_date) if args.to_date else now.date()
    start_time = _normalize_time(args.range_start)
    end_time = _normalize_time(args.range_end)
    metric_type = METRIC_TYPES[args.history_metric]
    client = KaipanlaClient(interval=args.interval, timeout=args.timeout, retries=args.retries)
    cache_dir = raw_dir / "auction_history"
    cache_dir.mkdir(parents=True, exist_ok=True)

    try:
        holidays = _fetch_holidays(client)
    except Exception as exc:
        print(f"交易日历获取失败：{exc}", flush=True)
        return 1

    normalized_rows: list[dict[str, str]] = []
    completed_days: list[str] = []
    cursor = end_date
    examined_days = 0
    max_examined_days = args.days + 45

    while len(completed_days) < args.days and examined_days < max_examined_days:
        candidate = cursor
        cursor -= timedelta(days=1)
        day_iso = candidate.isoformat()
        if candidate.weekday() >= 5 or day_iso in holidays:
            continue
        examined_days += 1
        day = day_iso.replace("-", "")
        request_params = {
            "day": day,
            "start_time": start_time,
            "end_time": end_time,
            "quota_type": metric_type,
            "sort_type": args.sort_type,
            "ratio": args.history_ratio,
            "page_size": args.page_size,
            "include_filter": False,
            "include_st": False,
            "include_motherboard": False,
            "include_gem": False,
            "include_tib": False,
            "include_bjs": False,
        }
        day_rows: list[dict[str, str]] = []
        offset = 0
        total: int | None = None
        try:
            while total is None or offset < total:
                page, page_total = _load_or_fetch_page(
                    client=client,
                    cache_dir=cache_dir,
                    request_params=request_params,
                    offset=offset,
                )
                if total is None:
                    total = page_total
                if not page:
                    if total and offset < total:
                        raise RuntimeError(
                            f"Historical ranking stopped at {offset}/{total} rows"
                        )
                    break
                day_rows.extend(page)
                offset += len(page)
                print(
                    f"{day_iso} 历史列表：{min(offset, total)}/{total} 条，"
                    f"区间 {start_time}-{end_time}",
                    flush=True,
                )
            if not day_rows:
                print(f"{day_iso} 无历史列表数据，跳过。", flush=True)
                continue
        except Exception as exc:
            print(f"{day_iso} 第 {offset} 条起请求失败：{exc}", flush=True)
            return 1

        normalized_rows.extend(day_rows)
        completed_days.append(day_iso)

    if len(completed_days) < args.days:
        print(
            f"仅找到 {len(completed_days)}/{args.days} 个有数据的交易日；"
            f"已完成页面检查 {examined_days} 天。",
            flush=True,
        )
        return 1

    normalized_rows.sort(key=lambda row: (row["交易日"], int(row["名次"]), row["个股代码"]))
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "historical_auction_net.csv"
    row_count = write_csv(output_path, HISTORICAL_AUCTION_NET_COLUMNS, normalized_rows)

    manifest_path = output_dir / "manifest.json"
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})
    manifest.update(
        {
            "schema_version": SCHEMA_VERSION,
            "source": "Kaipanla APK guest API",
            "generated_at": generated_at,
        }
    )
    manifest["datasets"]["historical_auction_net"] = {
        "status": "complete",
        "file": output_path.name,
        "columns": list(HISTORICAL_AUCTION_NET_COLUMNS),
        "rows": row_count,
        "stocks_per_day": {
            day: sum(row["交易日"] == day for row in normalized_rows)
            for day in sorted(completed_days)
        },
        "trading_days": sorted(completed_days),
        "intraday_interval": {"start": start_time, "end": end_time},
        "sorted_by": args.history_metric,
        "sort_direction": args.sort_type,
        "page_size": args.page_size,
        "request_count": client.request_count,
        "request_interval_seconds": args.interval,
        "endpoint": "HisStockRanking/HisRankingInfo_W8",
        "fetched_at": generated_at,
    }
    manifest["request_count"] = client.request_count
    write_json(manifest_path, manifest)

    if not args.no_snapshot:
        from .sync import _snapshot

        snapshot = _snapshot(output_dir, snapshots_dir, now)
        print(f"快照：{snapshot}", flush=True)
    print(
        f"全市场区间历史列表：{row_count} 条、{len(completed_days)} 个交易日 "
        f"→ {output_path}",
        flush=True,
    )
    return 0


def _fetch_holidays(client: KaipanlaClient) -> set[str]:
    payload = client.post_json(
        HISTORY_URL,
        {"c": "YiDongKanPan", "a": "GetHoliday", "UserID": "0", "Token": "0"},
    )
    errcode = str(payload.get("errcode", "0"))
    if errcode not in ("", "0"):
        raise APIResponseError(errcode, str(payload.get("errmsg", "")), "trading calendar")
    values = payload.get("List")
    if not isinstance(values, list):
        raise RuntimeError("Trading calendar response has no List array")
    return {str(value)[:10] for value in values if value}


def _load_or_fetch_page(
    *,
    client: KaipanlaClient,
    cache_dir: Path,
    request_params: dict[str, Any],
    offset: int,
) -> tuple[list[dict[str, str]], int]:
    cache_key = (
        f"{request_params['day']}_{request_params['start_time']}_{request_params['end_time']}"
        f"_type{request_params['quota_type']}_order{request_params['sort_type']}"
        f"_ratio{request_params['ratio']}_st{request_params['page_size']}_i{offset}.json"
    )
    cache_path = cache_dir / cache_key
    cached = read_json(cache_path)
    cached_rows = cached.get("rows")
    if (
        cached.get("cache_schema_version") == 2
        and cached.get("request_params") == request_params
        and isinstance(cached_rows, list)
    ):
        return cached_rows, int(cached.get("total", 0))

    payload = client.fetch_historical_stock_ranking_page(
        day=request_params["day"],
        start_time=request_params["start_time"],
        end_time=request_params["end_time"],
        quota_type=request_params["quota_type"],
        sort_type=request_params["sort_type"],
        index=offset,
        page_size=request_params["page_size"],
        ratio=request_params["ratio"],
        include_filter=request_params["include_filter"],
        include_st=request_params["include_st"],
        include_motherboard=request_params["include_motherboard"],
        include_gem=request_params["include_gem"],
        include_tib=request_params["include_tib"],
        include_bjs=request_params["include_bjs"],
    )
    total = int(payload.get("Count", 0) or 0)
    raw_rows = payload["list"]
    normalized = []
    for row_index, row in enumerate(raw_rows):
        if isinstance(row, list) and len(row) > FIELD_POSITIONS["main_net"]:
            normalized.append(_normalize_row(request_params, row, offset + row_index + 1))
    write_json(
        cache_path,
        {
            "endpoint": "HisStockRanking/HisRankingInfo_W8",
            "cache_schema_version": 2,
            "request_params": request_params,
            "offset": offset,
            "total": total,
            "returned": len(normalized),
            "rows": normalized,
        },
    )
    return normalized, total


def _normalize_row(params: dict[str, Any], row: list[Any], rank: int) -> dict[str, str]:
    day = str(params["day"])
    return {
        "交易日": f"{day[:4]}-{day[4:6]}-{day[6:8]}",
        "名次": str(rank),
        "区间开始时间": _display_time(str(params["start_time"])),
        "区间结束时间": _display_time(str(params["end_time"])),
        "个股代码": _cell(row, FIELD_POSITIONS["code"]),
        "个股名称": _cell(row, FIELD_POSITIONS["name"]),
        "所属板块": _cell(row, FIELD_POSITIONS["plate"]),
        "区间涨幅原始值": _cell(row, FIELD_POSITIONS["change"]),
        "区间成交额原始值": _cell(row, FIELD_POSITIONS["turnover"]),
        "2分钟成交额原始值": _cell(row, FIELD_POSITIONS["two_minute_turnover"]),
        "主力买入原始值": _cell(row, FIELD_POSITIONS["main_buy"]),
        "主力卖出原始值": _cell(row, FIELD_POSITIONS["main_sell"]),
        "区间主力净额原始值": _cell(row, FIELD_POSITIONS["main_net"]),
    }


def _cell(row: list[Any], position: int) -> str:
    value = row[position] if position < len(row) else ""
    return "" if value is None else str(value).strip()


def _parse_date(value: str) -> date:
    normalized = value.strip().replace("-", "")
    if len(normalized) != 8 or not normalized.isdigit():
        raise ValueError("--to-date must use YYYY-MM-DD or YYYYMMDD")
    return date(int(normalized[:4]), int(normalized[4:6]), int(normalized[6:8]))


def _normalize_time(value: str) -> str:
    normalized = value.strip().replace(":", "")
    if len(normalized) != 4 or not normalized.isdigit():
        raise ValueError("time values must use HH:MM or HHMM")
    hour, minute = int(normalized[:2]), int(normalized[2:])
    if hour > 23 or minute > 59:
        raise ValueError("invalid HH:MM time value")
    return normalized


def _display_time(value: str) -> str:
    return f"{value[:2]}:{value[2:]}"
