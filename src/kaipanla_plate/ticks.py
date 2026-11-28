"""Historical and current individual-stock FenBi2 detail APIs.

The APK's historical endpoint returns the whole requested trading day. Time
windows are therefore filtered locally after the response has been received.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .client import KaipanlaClient
from .schema import SCHEMA_VERSION, STOCK_TICK_COLUMNS, write_csv, write_json


SHANGHAI = timezone(timedelta(hours=8))


def fetch_historical_stock_ticks(
    client: KaipanlaClient,
    stock_id: str,
    day: str,
    *,
    start_time: str | None = None,
    end_time: str | None = None,
) -> dict[str, Any]:
    """Fetch historical FenBi2 rows for one stock and one day.

    Args:
        client: Configured :class:`KaipanlaClient`; its pacer enforces request
            spacing and its retries apply to transport errors.
        stock_id: Kaipanla stock ID, usually the six-digit A-share code.
        day: Trading day as ``YYYYMMDD`` or ``YYYY-MM-DD``.
        start_time: Optional inclusive local filter, ``HH:MM`` or ``HH:MM:SS``.
        end_time: Optional exclusive local filter, in the same formats. Supply
            it together with ``start_time``.

    Returns:
        A mapping with ``stock_id``, ``day``, ``total_count`` (server Count),
        ``received_count`` (raw fb row count), ``invalid_row_count``,
        ``filtered_count``, normalized range values, and normalized ``items``.
        Each item preserves the APK's known fields and the complete raw row.

    Example:
        client = KaipanlaClient(interval=1.0)
        result = fetch_historical_stock_ticks(
            client, "600000", "20261127", start_time="09:15", end_time="09:45"
        )
        filtered_count = result["filtered_count"]
    """
    normalized_day = _normalize_day(day)
    start, end = _normalize_range(start_time, end_time)
    payload = client.fetch_historical_stock_tick_payload(stock_id, normalized_day)
    return _normalize_payload(
        payload,
        stock_id=str(stock_id).strip(),
        fallback_day=normalized_day,
        start_time=start,
        end_time=end,
    )


def fetch_stock_tick_page(
    client: KaipanlaClient,
    stock_id: str,
    *,
    index: int = -1,
    count: int = 25,
    tick_type: int = 0,
) -> dict[str, Any]:
    """Fetch one current FenBi2 page (HTTP request, not a push subscription).

    Args:
        client: Configured :class:`KaipanlaClient`.
        stock_id: Kaipanla stock ID.
        index: APK ``Index`` paging value. ``-1`` requests the APK's initial
            page form, which omits both ``Index`` and ``Type``.
        count: APK ``st`` page size; defaults to the APK UI's 25 rows.
        tick_type: APK ``Type`` value, sent when ``index`` is not ``-1``. Its
            value is passed through unchanged because the APK does not expose
            a stable public enum for it.

    Returns:
        The same normalized response shape as
        :func:`fetch_historical_stock_ticks`; ``day`` comes from the response
        when present. This method fetches a page and does not keep a connection
        open for updates.

    Example:
        page = fetch_stock_tick_page(client, "600000", index=-1, count=25)
        returned_count = page["received_count"]
    """
    payload = client.fetch_stock_tick_page_payload(
        stock_id,
        index=index,
        count=count,
        tick_type=tick_type,
    )
    return _normalize_payload(
        payload,
        stock_id=str(stock_id).strip(),
        fallback_day="",
        start_time=None,
        end_time=None,
    )


def download_historical_stock_ticks(
    client: KaipanlaClient,
    stock_id: str,
    day: str,
    output_dir: str | Path,
    *,
    start_time: str | None = None,
    end_time: str | None = None,
) -> dict[str, Any]:
    """Download one stock/day to normalized CSV, raw JSON, and a manifest.

    The raw JSON always contains the full-day server response. If a time range
    is supplied, only the CSV is filtered. The range uses an inclusive start
    and exclusive end, so ``09:15`` to ``09:45`` means
    ``09:15:00 <= time < 09:45:00``.

    Args:
        client: Configured :class:`KaipanlaClient`.
        stock_id: Kaipanla stock ID.
        day: Trading day as ``YYYYMMDD`` or ``YYYY-MM-DD``.
        output_dir: Directory for CSV, raw JSON, and ``manifest.json``.
        start_time: Optional inclusive local filter start.
        end_time: Optional exclusive local filter end; requires start_time.

    Returns:
        Manifest mapping with output paths, request details, raw/server count,
        exported row count, fields, and request pacing metadata.

    Example:
        >>> download_historical_stock_ticks(
        ...     client, "600000", "20261127", "data/ticks/600000/20261127",
        ...     start_time="09:15", end_time="09:45",
        ... )
    """
    normalized_day = _normalize_day(day)
    start, end = _normalize_range(start_time, end_time)
    request_count_before = client.request_count
    stock_id = str(stock_id).strip()
    payload = client.fetch_historical_stock_tick_payload(stock_id, normalized_day)
    result = _normalize_payload(
        payload,
        stock_id=stock_id,
        fallback_day=normalized_day,
        start_time=start,
        end_time=end,
    )

    output_path = Path(output_dir).resolve()
    output_path.mkdir(parents=True, exist_ok=True)
    span = "all" if start is None else f"{start.replace(':', '')}-{end.replace(':', '')}"
    csv_path = output_path / f"stock_ticks_{stock_id}_{normalized_day}_{span}.csv"
    raw_path = output_path / f"stock_ticks_{stock_id}_{normalized_day}_raw.json"
    manifest_path = output_path / "manifest.json"
    row_count = write_csv(csv_path, STOCK_TICK_COLUMNS, result["items"])
    write_json(raw_path, payload)
    generated_at = datetime.now(SHANGHAI).isoformat(timespec="seconds")
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "source": "Kaipanla APK HTTP",
        "generated_at": generated_at,
        "dataset": "historical_stock_ticks",
        "endpoint": "StockL2History/GetStockFenBi2",
        "request": {
            "stock_id": stock_id,
            "day": normalized_day,
            "start_time_inclusive": start,
            "end_time_exclusive": end,
            "time_filter_applied_by": "client" if start is not None else "none",
        },
        "counts": {
            "server_count": result["total_count"],
            "received_rows": result["received_count"],
            "invalid_rows_skipped": result["invalid_row_count"],
            "exported_rows": row_count,
        },
        "columns": list(STOCK_TICK_COLUMNS),
        "files": {
            "csv": csv_path.name,
            "raw_json": raw_path.name,
            "manifest": manifest_path.name,
        },
        "request_count": client.request_count - request_count_before,
        "request_interval_seconds": client.pacer.interval,
    }
    write_json(manifest_path, manifest)
    return manifest


def normalize_stock_tick_payload(
    payload: dict[str, Any],
    stock_id: str,
    *,
    day: str = "",
    start_time: str | None = None,
    end_time: str | None = None,
) -> dict[str, Any]:
    """Normalize an APK ``fb`` response without making a network request.

    Args:
        payload: Raw APK response mapping containing an ``fb`` array.
        stock_id: Kaipanla stock identifier to attach to each normalized row.
        day: Fallback date if the response does not contain ``Day``.
        start_time: Optional inclusive local time filter start.
        end_time: Optional exclusive local time filter end; supply with start.

    Returns:
        The normalized response mapping described by
        :func:`fetch_historical_stock_ticks`.

    Example:
        result = normalize_stock_tick_payload(
            raw_payload, "600000", day="20261127",
            start_time="09:15", end_time="09:45",
        )
        filtered_count = result["filtered_count"]
    """
    start, end = _normalize_range(start_time, end_time)
    return _normalize_payload(
        payload,
        stock_id=stock_id,
        fallback_day=day,
        start_time=start,
        end_time=end,
    )


def _normalize_payload(
    payload: dict[str, Any],
    *,
    stock_id: str,
    fallback_day: str,
    start_time: str | None,
    end_time: str | None,
) -> dict[str, Any]:
    raw_items = payload.get("fb")
    if not isinstance(raw_items, list):
        raise RuntimeError("Kaipanla FenBi2 response has no fb array")
    day = str(payload.get("Day") or fallback_day).replace("-", "")
    normalized: list[dict[str, Any]] = []
    invalid_row_count = 0
    start_key = _time_key(start_time) if start_time else None
    end_key = _time_key(end_time) if end_time else None
    for raw_item in raw_items:
        if not isinstance(raw_item, list) or len(raw_item) < 8:
            invalid_row_count += 1
            continue
        time_value = str(raw_item[0]).strip()
        if start_key is not None or end_key is not None:
            item_key = _time_key(time_value)
            if start_key is not None and item_key < start_key:
                continue
            if end_key is not None and item_key >= end_key:
                continue
        normalized.append(
            {
                "个股代码": stock_id,
                "交易日": day,
                "时间": time_value,
                "价格原始值": raw_item[1],
                "价格颜色代码": raw_item[2],
                "成交量原始值": raw_item[3],
                "原始字段4_JSON": _json(raw_item[4]),
                "成交量颜色代码": raw_item[5],
                "原始字段6_JSON": _json(raw_item[6]),
                "成交金额原始值": raw_item[7],
                "原始明细_JSON": _json(raw_item),
            }
        )
    try:
        total_count = int(payload.get("Count", len(raw_items)) or 0)
    except (TypeError, ValueError):
        total_count = len(raw_items)
    return {
        "stock_id": stock_id,
        "day": day,
        "total_count": total_count,
        "received_count": len(raw_items),
        "invalid_row_count": invalid_row_count,
        "filtered_count": len(normalized),
        "start_time_inclusive": start_time,
        "end_time_exclusive": end_time,
        "items": normalized,
    }


def _normalize_day(value: str) -> str:
    normalized = str(value).strip().replace("-", "")
    if len(normalized) != 8 or not normalized.isdigit():
        raise ValueError("day must use YYYYMMDD or YYYY-MM-DD")
    datetime.strptime(normalized, "%Y%m%d")
    return normalized


def _normalize_range(start_time: str | None, end_time: str | None) -> tuple[str | None, str | None]:
    if (start_time is None) != (end_time is None):
        raise ValueError("start_time and end_time must be supplied together")
    if start_time is None:
        return None, None
    start = _normalize_time(start_time)
    end = _normalize_time(end_time)
    if _time_key(start) >= _time_key(end):
        raise ValueError("start_time must be earlier than end_time")
    return start, end


def _normalize_time(value: str) -> str:
    text = str(value).strip()
    if ":" in text:
        parts = text.split(":")
        if len(parts) not in (2, 3) or any(not part.isdigit() for part in parts):
            raise ValueError("time must use HH:MM or HH:MM:SS")
        if len(parts) == 2:
            parts.append("00")
        if any(len(part) not in (1, 2) for part in parts):
            raise ValueError("time must use HH:MM or HH:MM:SS")
        hour, minute, second = (int(part) for part in parts)
    else:
        digits = text
        if not digits.isdigit() or len(digits) not in (4, 5, 6):
            raise ValueError("time must use HHMM, HHMMSS, HH:MM, or HH:MM:SS")
        if len(digits) == 4:
            hour, minute, second = int(digits[:2]), int(digits[2:]), 0
        else:
            digits = digits.zfill(6)
            hour, minute, second = int(digits[:2]), int(digits[2:4]), int(digits[4:])
    if hour > 23 or minute > 59 or second > 59:
        raise ValueError("time is outside the valid 24-hour range")
    return f"{hour:02d}:{minute:02d}:{second:02d}"


def _time_key(value: str) -> int:
    normalized = _normalize_time(value)
    return int(normalized.replace(":", ""))


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def run_stock_tick_history(args: Any) -> int:
    """CLI handler for the historical stock tick CSV export."""
    client = KaipanlaClient(interval=args.interval, timeout=args.timeout, retries=args.retries)
    workspace = Path(args.workspace_root).resolve()
    day = _normalize_day(args.tick_date)
    start, end = _normalize_range(args.tick_start_time, args.tick_end_time)
    span = "all" if start is None else f"{start.replace(':', '')}-{end.replace(':', '')}"
    output_dir = Path(args.output_dir).resolve() if args.output_dir else (
        workspace / "data" / "kaipanla" / "historical_ticks" / str(args.stock_code) / day / span
    )
    try:
        manifest = download_historical_stock_ticks(
            client,
            args.stock_code,
            day,
            output_dir,
            start_time=start,
            end_time=end,
        )
    except Exception as exc:
        print(f"历史分笔下载失败：{exc}", flush=True)
        return 1
    print(
        f"历史分笔：{args.stock_code} {day}，服务端 {manifest['counts']['server_count']} 条，"
        f"导出 {manifest['counts']['exported_rows']} 条 → {output_dir}",
        flush=True,
    )
    return 0


def run_stock_tick_page(args: Any) -> int:
    """CLI handler for one current stock FenBi2 page."""
    client = KaipanlaClient(interval=args.interval, timeout=args.timeout, retries=args.retries)
    request_count_before = client.request_count
    try:
        payload = client.fetch_stock_tick_page_payload(
            args.stock_code,
            index=args.tick_index,
            count=args.tick_count,
            tick_type=args.tick_type,
        )
        result = normalize_stock_tick_payload(
            payload,
            args.stock_code,
        )
    except Exception as exc:
        print(f"个股当前分笔分页获取失败：{exc}", flush=True)
        return 1
    output_dir = Path(args.output_dir).resolve() if args.output_dir else (
        Path(args.workspace_root).resolve() / "data" / "kaipanla" / "current_ticks" / str(args.stock_code)
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / f"stock_ticks_{args.stock_code}_latest.csv"
    raw_path = output_dir / f"stock_ticks_{args.stock_code}_latest_raw.json"
    manifest_path = output_dir / "stock_ticks_latest_manifest.json"
    row_count = write_csv(csv_path, STOCK_TICK_COLUMNS, result["items"])
    write_json(raw_path, payload)
    manifest = {
        "schema_version": SCHEMA_VERSION,
        "source": "Kaipanla APK HTTP",
        "generated_at": datetime.now(SHANGHAI).isoformat(timespec="seconds"),
        "dataset": "current_stock_tick_page",
        "endpoint": "StockL2Data/GetStockFenBi2",
        "request": {
            "stock_id": str(args.stock_code),
            "index": args.tick_index,
            "count": args.tick_count,
            "type": args.tick_type if args.tick_index != -1 else None,
        },
        "response": {
            "day": result["day"],
            "server_count": result["total_count"],
            "received_rows": result["received_count"],
            "invalid_rows_skipped": result["invalid_row_count"],
            "exported_rows": row_count,
        },
        "columns": list(STOCK_TICK_COLUMNS),
        "files": {"csv": csv_path.name, "raw_json": raw_path.name},
        "request_count": client.request_count - request_count_before,
        "request_interval_seconds": client.pacer.interval,
        "delivery": "HTTP page request; not a push subscription",
    }
    write_json(manifest_path, manifest)
    print(
        f"当前分笔页：{args.stock_code}，返回 {row_count} 条 → {csv_path}",
        flush=True,
    )
    return 0
