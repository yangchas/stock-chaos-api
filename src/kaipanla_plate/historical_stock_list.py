"""Download historical all-stock ranking rows for a selected intraday interval."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .client import KaipanlaClient
from .schema import HISTORICAL_STOCK_LIST_COLUMNS, SCHEMA_VERSION, write_csv, write_json


# Verified against HisStockRanking/HisRankingInfo_W8. The live bidding list's
# serverType values are a separate protocol and must not be reused here.
HISTORY_SORT_TYPES = {
    "main-net": 1,
    "two-minute-turnover": 2,
    "main-buy": 3,
    "turnover": 8,
}

FIELD_POSITIONS = {
    "code": 0,
    "name": 1,
    "plate": 4,
    "change": 6,
    "turnover": 7,
    "main_buy": 11,
    "main_sell": 12,
    "main_net": 13,
    "two_minute_turnover": 55,
}

AUCTION_INTERVAL = ("0925", "0930")


def fetch_historical_stock_list_page(
    client: KaipanlaClient,
    *,
    day: str,
    start_time: str,
    end_time: str,
    sort_by: str = "main-net",
    descending: bool = True,
    index: int = 0,
    page_size: int = 2000,
    ratio: int = 4,
    include_filter: bool = False,
    include_st: bool = False,
    include_motherboard: bool = False,
    include_gem: bool = False,
    include_tib: bool = False,
    include_bjs: bool = False,
    include_raw: bool = False,
) -> dict[str, Any]:
    """Fetch and normalize one page of the APK historical stock ranking.

    ``day`` accepts YYYY-MM-DD or YYYYMMDD. Intraday boundaries accept HH:MM,
    HHMM, HH:MM:SS, or HHMMSS; seconds are removed because this endpoint's APK
    request uses minute precision.
    """
    normalized_day = _normalize_day(day)
    normalized_start = _normalize_time(start_time)
    normalized_end = _normalize_time(end_time)
    _validate_interval(normalized_start, normalized_end)
    _validate_page(index, page_size)
    if sort_by not in HISTORY_SORT_TYPES:
        raise ValueError(f"Unsupported sort_by {sort_by!r}; choose from {', '.join(HISTORY_SORT_TYPES)}")
    if ratio < 0:
        raise ValueError("ratio must be non-negative")

    payload = client.fetch_historical_stock_ranking_page(
        day=normalized_day,
        start_time=normalized_start,
        end_time=normalized_end,
        quota_type=HISTORY_SORT_TYPES[sort_by],
        sort_type=1 if descending else 0,
        index=index,
        page_size=page_size,
        ratio=ratio,
        include_filter=include_filter,
        include_st=include_st,
        include_motherboard=include_motherboard,
        include_gem=include_gem,
        include_tib=include_tib,
        include_bjs=include_bjs,
    )
    try:
        total = int(payload.get("Count", 0) or 0)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("Historical stock ranking returned an invalid Count") from exc

    rows: list[dict[str, str]] = []
    for row_offset, row in enumerate(payload["list"]):
        if not isinstance(row, list) or len(row) <= FIELD_POSITIONS["main_net"]:
            continue
        normalized = _normalize_row(
            row,
            day=normalized_day,
            start_time=normalized_start,
            end_time=normalized_end,
            rank=index + row_offset + 1,
        )
        rows.append(normalized)

    result = {
        "schema_version": SCHEMA_VERSION,
        "endpoint": "HisStockRanking/HisRankingInfo_W8",
        "交易日": _display_day(normalized_day),
        "区间开始时间": _display_time(normalized_start),
        "区间结束时间": _display_time(normalized_end),
        "排序字段": sort_by,
        "排序方向": "降序" if descending else "升序",
        "起始位置": index,
        "服务端总数": total,
        "本页数量": len(rows),
        "rows": rows,
    }
    if include_raw:
        result["raw"] = payload
    return result


def download_historical_stock_list(
    *,
    day: str,
    start_time: str,
    end_time: str,
    sort_by: str = "main-net",
    descending: bool = True,
    page_size: int = 2000,
    max_rows: int | None = None,
    output_path: str | Path | None = None,
    client: KaipanlaClient | None = None,
    interval: float = 1.0,
    timeout: float = 30.0,
    retries: int = 4,
    ratio: int = 4,
    include_filter: bool = False,
    include_st: bool = False,
    include_motherboard: bool = False,
    include_gem: bool = False,
    include_tib: bool = False,
    include_bjs: bool = False,
) -> dict[str, Any]:
    """Download all or a bounded prefix of one day's interval stock list.

    Values are kept in the raw units returned by Kaipanla. For the APK auction
    window (09:25–09:30), the result additionally exposes auction-named aliases
    from that interval's turnover and main-net columns. These are historical
    interval values, not the separate live auction socket's serverType fields.
    ``output_path`` optionally writes the normalized UTF-8 BOM CSV.
    """
    normalized_day = _normalize_day(day)
    normalized_start = _normalize_time(start_time)
    normalized_end = _normalize_time(end_time)
    _validate_interval(normalized_start, normalized_end)
    _validate_page(0, page_size)
    if max_rows is not None and max_rows < 1:
        raise ValueError("max_rows must be positive when supplied")
    if sort_by not in HISTORY_SORT_TYPES:
        raise ValueError(f"Unsupported sort_by {sort_by!r}; choose from {', '.join(HISTORY_SORT_TYPES)}")

    client = client or KaipanlaClient(interval=interval, timeout=timeout, retries=retries)
    requests_before = client.request_count
    rows: list[dict[str, str]] = []
    total: int | None = None
    pages = 0
    offset = 0
    while total is None or offset < total:
        if max_rows is not None and len(rows) >= max_rows:
            break
        request_size = page_size
        if max_rows is not None:
            request_size = min(request_size, max_rows - len(rows))
        page = fetch_historical_stock_list_page(
            client,
            day=normalized_day,
            start_time=normalized_start,
            end_time=normalized_end,
            sort_by=sort_by,
            descending=descending,
            index=offset,
            page_size=request_size,
            ratio=ratio,
            include_filter=include_filter,
            include_st=include_st,
            include_motherboard=include_motherboard,
            include_gem=include_gem,
            include_tib=include_tib,
            include_bjs=include_bjs,
        )
        if total is None:
            total = page["服务端总数"]
        current_rows = page["rows"]
        if not current_rows:
            break
        rows.extend(current_rows)
        pages += 1
        offset += len(current_rows)
        if len(current_rows) < request_size:
            break

    metadata: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "endpoint": "HisStockRanking/HisRankingInfo_W8",
        "交易日": _display_day(normalized_day),
        "区间开始时间": _display_time(normalized_start),
        "区间结束时间": _display_time(normalized_end),
        "排序字段": sort_by,
        "排序方向": "降序" if descending else "升序",
        "服务端总数": total or 0,
        "下载数量": len(rows),
        "页数": pages,
        "是否完整": len(rows) >= (total or 0),
        "请求数": client.request_count - requests_before,
        "请求间隔秒": client.pacer.interval,
        "竞价字段说明": (
            "竞价金额/净额取自09:25–09:30区间成交额/区间主力净额；"
            "其他区间不标注为竞价字段。"
            if (normalized_start, normalized_end) == AUCTION_INTERVAL
            else "当前区间不属于09:25–09:30，竞价金额/净额字段留空。"
        ),
        "rows": rows,
    }
    if output_path is not None:
        target = Path(output_path)
        write_csv(target, HISTORICAL_STOCK_LIST_COLUMNS, rows)
        metadata["CSV文件"] = str(target.resolve())
        metadata["CSV字段"] = list(HISTORICAL_STOCK_LIST_COLUMNS)
        manifest_path = target.with_suffix(".manifest.json")
        write_json(
            manifest_path,
            {
                "schema_version": SCHEMA_VERSION,
                "dataset": "historical_stock_list",
                "source": "Kaipanla APK guest API",
                "endpoint": metadata["endpoint"],
                "generated_at": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(timespec="seconds"),
                "trading_day": metadata["交易日"],
                "intraday_interval": {
                    "start": normalized_start,
                    "end": normalized_end,
                },
                "sort_by": sort_by,
                "sort_direction": "descending" if descending else "ascending",
                "page_size": page_size,
                "max_rows": max_rows,
                "server_total": metadata["服务端总数"],
                "rows": metadata["下载数量"],
                "complete": metadata["是否完整"],
                "request_count": metadata["请求数"],
                "request_interval_seconds": metadata["请求间隔秒"],
                "columns": list(HISTORICAL_STOCK_LIST_COLUMNS),
                "auction_fields_note": metadata["竞价字段说明"],
                "file": target.name,
            },
        )
        metadata["清单文件"] = str(manifest_path.resolve())
    return metadata


def _normalize_row(
    row: list[Any], *, day: str, start_time: str, end_time: str, rank: int
) -> dict[str, str]:
    auction_window = (start_time, end_time) == AUCTION_INTERVAL
    interval_turnover = _cell(row, FIELD_POSITIONS["turnover"])
    interval_main_net = _cell(row, FIELD_POSITIONS["main_net"])
    return {
        "交易日": _display_day(day),
        "名次": str(rank),
        "区间开始时间": _display_time(start_time),
        "区间结束时间": _display_time(end_time),
        "个股代码": _cell(row, FIELD_POSITIONS["code"]),
        "个股名称": _cell(row, FIELD_POSITIONS["name"]),
        "所属板块": _cell(row, FIELD_POSITIONS["plate"]),
        "区间涨幅原始值": _cell(row, FIELD_POSITIONS["change"]),
        "区间成交额原始值": interval_turnover,
        "2分钟成交额原始值": _cell(row, FIELD_POSITIONS["two_minute_turnover"]),
        "主力买入原始值": _cell(row, FIELD_POSITIONS["main_buy"]),
        "主力卖出原始值": _cell(row, FIELD_POSITIONS["main_sell"]),
        "区间主力净额原始值": interval_main_net,
        "竞价金额原始值": interval_turnover if auction_window else "",
        "竞价净额原始值": interval_main_net if auction_window else "",
    }


def _cell(row: list[Any], position: int) -> str:
    value = row[position] if position < len(row) else ""
    return "" if value is None else str(value).strip()


def _normalize_day(value: str) -> str:
    normalized = str(value).strip().replace("-", "")
    if len(normalized) != 8 or not normalized.isdigit():
        raise ValueError("day must use YYYY-MM-DD or YYYYMMDD")
    datetime.strptime(normalized, "%Y%m%d")
    return normalized


def _normalize_time(value: str) -> str:
    normalized = str(value).strip().replace(":", "")
    if len(normalized) == 6 and normalized.isdigit():
        normalized = normalized[:4]
    if len(normalized) != 4 or not normalized.isdigit():
        raise ValueError("times must use HH:MM, HHMM, HH:MM:SS, or HHMMSS")
    hour, minute = int(normalized[:2]), int(normalized[2:])
    if hour > 23 or minute > 59:
        raise ValueError(f"invalid time: {value!r}")
    return normalized


def _validate_page(index: int, page_size: int) -> None:
    if index < 0:
        raise ValueError("index must be non-negative")
    if page_size < 1 or page_size > 2000:
        raise ValueError("page_size must be between 1 and 2000")


def _validate_interval(start_time: str, end_time: str) -> None:
    if start_time >= end_time:
        raise ValueError("end_time must be later than start_time")


def _display_day(day: str) -> str:
    return f"{day[:4]}-{day[4:6]}-{day[6:8]}"


def _display_time(value: str) -> str:
    return f"{value[:2]}:{value[2:4]}"
