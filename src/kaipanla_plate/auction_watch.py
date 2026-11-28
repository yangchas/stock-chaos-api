"""Capture the APK's 打板 → 竞价 stock list and its row-level pushes."""

from __future__ import annotations

import csv
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from .challenge import fetch_auction_bidding
from .schema import SCHEMA_VERSION, read_json, write_csv, write_json


EVENT_COLUMNS = (
    "采集时间", "行情日期", "事件类型", "更新类型", "榜单变化", "列表行索引",
    "上一名次", "当前名次", "列表起始位置", "本页数量", "服务端总数",
    "竞价板块类型代码", "排序指标代码", "排序方式代码", "增量行索引列表_JSON",
    "个股代码", "个股名称", "涨停委买额原始值", "竞价涨幅原始值",
    "竞价净额原始值", "竞价换手原始值", "竞价成交额原始值", "股票标签原文",
    "融资标签代码", "警示标签原文", "行情指标原始值_JSON", "原始个股字段_JSON",
)
CURRENT_COLUMNS = (
    "名次", "个股代码", "个股名称", "涨停委买额原始值", "竞价涨幅原始值",
    "竞价净额原始值", "竞价换手原始值", "竞价成交额原始值", "股票标签原文",
    "融资标签代码", "警示标签原文", "最后更新时间", "行情指标原始值_JSON",
    "原始个股字段_JSON",
)
SEEN_COLUMNS = (
    "个股代码", "个股名称", "首次出现时间", "最近出现时间", "当前名次", "最佳名次",
)


def run_auction_watch(
    *,
    args: Any,
    analysis_dir: Path | None,
    output_dir: Path,
    raw_dir: Path,
    snapshots_dir: Path,
    now: datetime,
    generated_at: str,
) -> int:
    """Subscribe once to command 2103 and maintain event/current/seen CSVs."""
    del snapshots_dir  # A completed capture is snapshotted by the sync layer.
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_root = Path(raw_dir) / "auction_watch"
    raw_root.mkdir(parents=True, exist_ok=True)
    events_path = output_dir / "auction_bidding_events.csv"
    current_path = output_dir / "auction_bidding_current.csv"
    seen_path = output_dir / "auction_bidding_seen.csv"
    manifest_path = output_dir / "manifest.json"

    order_type = int(getattr(args, "auction_order_type", 18))
    sort_type = int(getattr(args, "sort_type", 1))
    start = int(getattr(args, "start", 0))
    count = int(getattr(args, "count", 30))
    params = {
        "pid_type": 8,
        "order_type": order_type,
        "sort_type": sort_type,
        "start": start,
        "count": count,
        "cx_type": int(getattr(args, "cx_type", 0)),
        "st_type": int(getattr(args, "st_type", 0)),
        "zb_type": int(getattr(args, "zb_type", 0)),
        "cyb_type": int(getattr(args, "cyb_type", 0)),
        "kcb_type": int(getattr(args, "kcb_type", 0)),
    }
    slots: dict[int, dict[str, Any]] = {}
    seen: dict[str, dict[str, Any]] = {}
    totals = {"snapshots": 0, "row_events": 0, "exit_events": 0}
    server_total = 0
    data_day = ""
    metadata: dict[str, Any] = {}
    errors: list[str] = []
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})

    def current_rows() -> list[dict[str, Any]]:
        rows = []
        for position, slot in sorted(slots.items()):
            item = slot["item"]
            rows.append({
                "名次": position + 1,
                "个股代码": item.get("stock_id", ""),
                "个股名称": item.get("stock_name", ""),
                "涨停委买额原始值": item.get("limit_bid_amount_raw", ""),
                "竞价涨幅原始值": item.get("auction_change_raw", ""),
                "竞价净额原始值": item.get("auction_net_amount_raw", ""),
                "竞价换手原始值": item.get("auction_turnover_rate_raw", ""),
                "竞价成交额原始值": item.get("auction_turnover_raw", ""),
                "股票标签原文": item.get("stock_tag", ""),
                "融资标签代码": item.get("financing_tag", ""),
                "警示标签原文": item.get("warn_tag", ""),
                "最后更新时间": slot["received_at"],
                "行情指标原始值_JSON": _json(item.get("quotas_raw", [])),
                "原始个股字段_JSON": _json(item),
            })
        return rows

    def seen_rows() -> list[dict[str, Any]]:
        active_ranks = {
            str(slot["item"].get("stock_id", "")): position + 1
            for position, slot in slots.items()
            if slot["item"].get("stock_id")
        }
        rows = []
        for code, record in sorted(seen.items()):
            rows.append({
                "个股代码": code,
                "个股名称": record["name"],
                "首次出现时间": record["first_seen"],
                "最近出现时间": record["last_seen"],
                "当前名次": active_ranks.get(code, ""),
                "最佳名次": record["best_rank"],
            })
        return rows

    def manifest_payload(status: str) -> dict[str, Any]:
        payload = dict(manifest)
        payload.setdefault("datasets", {})
        payload.update({
            "schema_version": SCHEMA_VERSION,
            "source": "Kaipanla APK",
            "generated_at": generated_at,
            "request_count": 1,
        })
        payload["datasets"]["auction_bidding"] = {
            "source": "APK guest Socket HQDaBan.SubDaBanStockList, command 2103",
            "events_file": events_path.name,
            "current_file": current_path.name,
            "seen_file": seen_path.name,
            "event_columns": list(EVENT_COLUMNS),
            "current_columns": list(CURRENT_COLUMNS),
            "seen_columns": list(SEEN_COLUMNS),
            "request_params": params,
            "metric_name": "涨停委买额" if order_type == 18 else "",
            "snapshots": totals["snapshots"],
            "row_update_events": totals["row_events"],
            "exit_events": totals["exit_events"],
            "unique_current_stocks": len(current_rows()),
            "unique_seen_stocks": len(seen),
            "server_total": server_total,
            "data_day": data_day,
            "capture_duration_seconds": args.duration,
            "metadata": metadata,
            "errors": list(errors),
            "status": status,
            "note": "One command 2103 socket subscription; row indexes are applied as live top-list updates.",
        }
        return payload

    def flush_state(status: str = "running") -> None:
        write_csv(current_path, CURRENT_COLUMNS, current_rows())
        write_csv(seen_path, SEEN_COLUMNS, seen_rows())
        write_json(manifest_path, manifest_payload(status))

    def push_snapshot(snapshot: dict[str, Any], event_writer: csv.DictWriter) -> None:
        nonlocal server_total, data_day
        items = snapshot.get("items", [])
        indexes = [int(value) for value in snapshot.get("indexes", [])]
        is_full = not indexes
        if is_full:
            positions = list(range(int(snapshot.get("index", start)), int(snapshot.get("index", start)) + len(items)))
        elif len(indexes) == len(items):
            positions = indexes
        else:
            raise RuntimeError(
                f"command 2103 delta has {len(indexes)} indexes for {len(items)} items"
            )

        old_by_code: dict[str, tuple[int, dict[str, Any]]] = {}
        for position, slot in slots.items():
            code = str(slot["item"].get("stock_id", "")).strip()
            if code and (code not in old_by_code or position < old_by_code[code][0]):
                old_by_code[code] = (position, slot["item"])

        if is_full:
            slots.clear()
        received_at = str(snapshot.get("received_at") or datetime.now().astimezone().isoformat(timespec="milliseconds"))
        accepted: list[tuple[int, dict[str, Any]]] = []
        for position, item in zip(positions, items):
            if not isinstance(item, dict):
                continue
            # Keep this capture limited to the requested page, matching the APK request.
            if position < start or position >= start + count:
                continue
            code = str(item.get("stock_id", "")).strip()
            if not code:
                continue
            slots[position] = {"item": item, "received_at": received_at}
            accepted.append((position, item))
            rank = position + 1
            record = seen.get(code)
            name = str(item.get("stock_name", ""))
            if record is None:
                seen[code] = {
                    "name": name, "first_seen": received_at, "last_seen": received_at,
                    "best_rank": rank,
                }
            else:
                if name:
                    record["name"] = name
                record["last_seen"] = received_at
                record["best_rank"] = min(record["best_rank"], rank)

        current_by_code: dict[str, int] = {}
        for position, slot in slots.items():
            code = str(slot["item"].get("stock_id", "")).strip()
            if code:
                current_by_code[code] = min(position, current_by_code.get(code, position))

        update_type = "全量" if is_full else "增量"
        indexes_json = _json(indexes)
        totals["snapshots"] += 1
        server_total = int(snapshot.get("max_size", 0))
        data_day = str(snapshot.get("date", ""))
        for position, item in accepted:
            code = str(item.get("stock_id", "")).strip()
            previous = old_by_code.get(code)
            if previous is None:
                change = "重新入榜" if code in seen and seen[code]["first_seen"] != received_at else "新入榜"
                previous_rank: Any = ""
            else:
                previous_rank = previous[0] + 1
                change = "名次变化" if previous[0] != position else "行情更新"
            event_writer.writerow(_event_row(
                snapshot, item, received_at, update_type, change, position,
                previous_rank, position + 1, params, indexes_json,
            ))
            totals["row_events"] += 1

        old_codes = set(old_by_code)
        new_codes = set(current_by_code)
        for code in sorted(old_codes - new_codes):
            position, item = old_by_code[code]
            event_writer.writerow(_event_row(
                snapshot, item, received_at, update_type, "退出榜单", position,
                position + 1, "", params, indexes_json, event_type="榜单成员退出",
            ))
            totals["exit_events"] += 1
        event_writer_stream.flush()
        flush_state("running")

    with events_path.open("w", encoding="utf-8-sig", newline="") as event_stream:
        event_writer = csv.DictWriter(
            event_stream, fieldnames=list(EVENT_COLUMNS), extrasaction="ignore", lineterminator="\n",
        )
        event_writer.writeheader()
        event_stream.flush()
        event_writer_stream = event_stream
        flush_state("running")
        try:
            _, metadata = fetch_auction_bidding(
                analysis_dir=analysis_dir,
                raw_dir=raw_root,
                order_type=order_type,
                sort_type=sort_type,
                start=start,
                count=count,
                cx_type=params["cx_type"],
                st_type=params["st_type"],
                zb_type=params["zb_type"],
                cyb_type=params["cyb_type"],
                kcb_type=params["kcb_type"],
                duration=args.duration,
                timeout=args.timeout,
                on_snapshot=lambda snapshot: push_snapshot(snapshot, event_writer),
                collect_snapshots=False,
            )
            flush_state("complete")
        except KeyboardInterrupt:
            errors.append("capture interrupted by user")
            flush_state("interrupted")
            return 130
        except Exception as exc:
            errors.append(str(exc))
            flush_state("failed")
            raise

    print(
        f"打板竞价监听：command 2103，涨停委买额 serverType={order_type}，"
        f"方向码={sort_type}，当前 {len(current_rows())} 只，盘中累计 {len(seen)} 只，"
        f"事件 {totals['row_events']} 条 → {events_path}",
        flush=True,
    )
    if not args.no_snapshot:
        from .sync import _snapshot

        snapshot_path = _snapshot(output_dir, snapshots_dir, now)
        print(f"快照：{snapshot_path}", flush=True)
    return 0


def _event_row(
    snapshot: Mapping[str, Any], item: Mapping[str, Any], received_at: str,
    update_type: str, change: str, position: int, previous_rank: Any,
    current_rank: Any, params: Mapping[str, Any], indexes_json: str,
    event_type: str = "行情更新",
) -> dict[str, Any]:
    return {
        "采集时间": received_at,
        "行情日期": snapshot.get("date", ""),
        "事件类型": event_type,
        "更新类型": update_type,
        "榜单变化": change,
        "列表行索引": position,
        "上一名次": previous_rank,
        "当前名次": current_rank,
        "列表起始位置": snapshot.get("index", params["start"]),
        "本页数量": snapshot.get("count", params["count"]),
        "服务端总数": snapshot.get("max_size", ""),
        "竞价板块类型代码": snapshot.get("pid_type", 8),
        "排序指标代码": snapshot.get("order_type", params["order_type"]),
        "排序方式代码": snapshot.get("sort_type", params["sort_type"]),
        "增量行索引列表_JSON": indexes_json,
        "个股代码": item.get("stock_id", ""),
        "个股名称": item.get("stock_name", ""),
        "涨停委买额原始值": item.get("limit_bid_amount_raw", ""),
        "竞价涨幅原始值": item.get("auction_change_raw", ""),
        "竞价净额原始值": item.get("auction_net_amount_raw", ""),
        "竞价换手原始值": item.get("auction_turnover_rate_raw", ""),
        "竞价成交额原始值": item.get("auction_turnover_raw", ""),
        "股票标签原文": item.get("stock_tag", ""),
        "融资标签代码": item.get("financing_tag", ""),
        "警示标签原文": item.get("warn_tag", ""),
        "行情指标原始值_JSON": _json(item.get("quotas_raw", [])),
        "原始个股字段_JSON": _json(item),
    }


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
