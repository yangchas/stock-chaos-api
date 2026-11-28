"""Run several independent APK command 3004 rankings and merge by stock code."""

from __future__ import annotations

import csv
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from .challenge import BUNDLED_ANALYSIS_DIR, fetch_realtime_stock_quotes
from .schema import SCHEMA_VERSION, read_json, write_csv, write_json


BUNDLED_WATCH_CONFIG = BUNDLED_ANALYSIS_DIR / "realtime_watch_views.json"
EVENT_COLUMNS = (
    "采集时间", "行情时间戳", "视图ID", "视图名称", "指标名称", "事件类型", "更新类型",
    "榜单变化", "列表行索引", "上一榜单名次", "榜单名次", "请求起始位置", "请求数量", "服务端总数",
    "行情指标类型代码", "排序方式代码", "过滤条件_JSON", "交易日列表_JSON",
    "表头名称列表_JSON", "增量行索引列表_JSON", "个股代码", "个股名称", "最新价原始值",
    "榜单指标原始值", "行情指标原始值_JSON", "竞价扩展对象_JSON", "原始个股字段_JSON",
)
CURRENT_COLUMNS = (
    "个股代码", "个股名称", "最新价原始值", "最后更新时间", "当前榜单ID列表_JSON",
    "榜单成员关系_JSON", "原始个股字段_JSON",
)
SEEN_COLUMNS = (
    "个股代码", "个股名称", "首次出现时间", "最近出现时间", "当前榜单ID列表_JSON",
    "历史榜单ID列表_JSON", "超过唯一股票目标",
)
FILTER_DEFAULTS = {
    "limit_type": 0,
    "cx_type": 0,
    "st_type": 0,
    "zb_type": 0,
    "cyb_type": 0,
    "kcb_type": 0,
    "bjs_type": 1,
    "index_type": "",
}


def load_watch_config(path: Path | None = None) -> dict[str, Any]:
    """Load and validate a watch config, using the packaged four-list preset by default."""
    config_path = Path(path).resolve() if path else BUNDLED_WATCH_CONFIG
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Could not read realtime watch config {config_path}: {exc}") from exc
    if not isinstance(config, dict) or config.get("version") != 1:
        raise ValueError("realtime watch config must be a JSON object with version=1")
    views = config.get("views")
    if not isinstance(views, list) or not views:
        raise ValueError("realtime watch config must contain a non-empty views array")
    ids: set[str] = set()
    normalized: list[dict[str, Any]] = []
    for index, raw in enumerate(views):
        if not isinstance(raw, dict):
            raise ValueError(f"views[{index}] must be an object")
        view = dict(raw)
        view_id = str(view.get("id", "")).strip()
        if not view_id or any(char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for char in view_id):
            raise ValueError(f"views[{index}].id must contain only letters, digits, underscore, or hyphen")
        if view_id in ids:
            raise ValueError(f"duplicate realtime watch view id: {view_id}")
        ids.add(view_id)
        view["id"] = view_id
        view["name"] = str(view.get("name") or view_id)
        for field in ("quota_type", "sort_type", "start", "count"):
            try:
                view[field] = int(view[field])
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"views[{index}].{field} must be an integer") from exc
        if view["sort_type"] not in (0, 1) or view["count"] < 1 or view["start"] < 0:
            raise ValueError(f"views[{index}] requires sort_type 0/1, count >= 1, and start >= 0")
        position = view.get("array_position")
        if position is not None:
            try:
                view["array_position"] = int(position)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"views[{index}].array_position must be an integer") from exc
            if view["array_position"] < 0:
                raise ValueError(f"views[{index}].array_position cannot be negative")
        filters = view.get("filters", {})
        if not isinstance(filters, dict):
            raise ValueError(f"views[{index}].filters must be an object")
        view["filters"] = {**FILTER_DEFAULTS, **filters}
        normalized.append(view)
    try:
        target = int(config.get("unique_stock_target", 500))
        stagger = float(config.get("startup_stagger_seconds", 1.5))
    except (TypeError, ValueError) as exc:
        raise ValueError("unique_stock_target and startup_stagger_seconds must be numeric") from exc
    if target < 1 or stagger < 0:
        raise ValueError("unique_stock_target must be positive and startup stagger cannot be negative")
    config["unique_stock_target"] = target
    config["startup_stagger_seconds"] = stagger
    config["views"] = normalized
    return config


def run_realtime_watch(
    *,
    args: Any,
    analysis_dir: Path | None,
    output_dir: Path,
    raw_dir: Path,
    snapshots_dir: Path,
    now: datetime,
    generated_at: str,
) -> int:
    """Subscribe to configured rankings concurrently and maintain three stable CSVs."""
    del snapshots_dir  # A long capture is snapshotted by the sync layer on normal completion.
    config = load_watch_config(getattr(args, "watch_config", None))
    views = config["views"]
    if len(views) > 16:
        raise ValueError("realtime-watch supports at most 16 concurrent list subscriptions")
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_root = Path(raw_dir) / "realtime_watch"
    raw_root.mkdir(parents=True, exist_ok=True)
    events_path = output_dir / "realtime_watch_events.csv"
    current_path = output_dir / "realtime_watch_current.csv"
    seen_path = output_dir / "realtime_watch_seen.csv"
    manifest_path = output_dir / "manifest.json"
    target_count = config["unique_stock_target"]
    lock = threading.RLock()
    stop_event = threading.Event()
    states: dict[str, dict[str, Any]] = {
        view["id"]: {"view": view, "slots": {}, "snapshots": 0, "row_events": 0, "last_total": 0}
        for view in views
    }
    seen: dict[str, dict[str, Any]] = {}
    totals = {"snapshots": 0, "row_events": 0, "membership_exits": 0}
    completed_views: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})

    with events_path.open("w", encoding="utf-8-sig", newline="") as event_stream:
        event_writer = csv.DictWriter(
            event_stream, fieldnames=list(EVENT_COLUMNS), extrasaction="ignore", lineterminator="\n"
        )
        event_writer.writeheader()
        event_stream.flush()

        def current_rows() -> list[dict[str, Any]]:
            by_code: dict[str, dict[str, Any]] = {}
            for view_id, state in states.items():
                view = state["view"]
                by_view: dict[str, tuple[int, dict[str, Any]]] = {}
                for position, slot in sorted(state["slots"].items()):
                    item = slot["item"]
                    code = str(item.get("stock_id", "")).strip()
                    if code and (code not in by_view or position < by_view[code][0]):
                        by_view[code] = (position, slot)
                for code, (position, slot) in by_view.items():
                    entry = by_code.setdefault(code, {"memberships": []})
                    item = slot["item"]
                    metric = _metric_value(item, view)
                    entry["memberships"].append({
                        "view_id": view_id,
                        "view_name": view["name"],
                        "metric_name": view.get("metric_name", ""),
                        "quota_type": view["quota_type"],
                        "rank": position + 1,
                        "metric_value": metric,
                        "received_at": slot["received_at"],
                        "timestamp": slot.get("timestamp", ""),
                        "item": item,
                    })
            rows: list[dict[str, Any]] = []
            for code in sorted(by_code):
                entry = by_code[code]
                memberships = sorted(entry["memberships"], key=lambda value: (value["view_id"], value["rank"]))
                latest = max(memberships, key=lambda value: value["received_at"])
                item = latest["item"]
                quotas = item.get("quotas", [])
                rows.append({
                    "个股代码": code,
                    "个股名称": item.get("stock_name", ""),
                    "最新价原始值": quotas[1] if isinstance(quotas, list) and len(quotas) > 1 else "",
                    "最后更新时间": latest["received_at"],
                    "当前榜单ID列表_JSON": _json([value["view_id"] for value in memberships]),
                    "榜单成员关系_JSON": _json([
                        {
                            **{key: value[key] for key in ("view_id", "view_name", "metric_name", "quota_type", "rank", "metric_value", "received_at", "timestamp")},
                            "raw_item": value["item"],
                        }
                        for value in memberships
                    ]),
                    "原始个股字段_JSON": _json(item),
                })
            return rows

        def seen_rows() -> list[dict[str, Any]]:
            active_by_code: dict[str, set[str]] = {}
            for view_id, state in states.items():
                for slot in state["slots"].values():
                    code = str(slot["item"].get("stock_id", "")).strip()
                    if code:
                        active_by_code.setdefault(code, set()).add(view_id)
            rows = []
            over_target = len(seen) > target_count
            for code in sorted(seen):
                value = seen[code]
                rows.append({
                    "个股代码": code,
                    "个股名称": value["name"],
                    "首次出现时间": value["first_seen"],
                    "最近出现时间": value["last_seen"],
                    "当前榜单ID列表_JSON": _json(sorted(active_by_code.get(code, set()))),
                    "历史榜单ID列表_JSON": _json(sorted(value["view_ids"])),
                    "超过唯一股票目标": "是" if over_target else "否",
                })
            return rows

        def manifest_payload(*, finished: bool) -> dict[str, Any]:
            payload = dict(manifest)
            payload.setdefault("datasets", {})
            payload.update({
                "schema_version": SCHEMA_VERSION,
                "source": "Kaipanla APK",
                "generated_at": generated_at,
                "request_count": len(views),
            })
            payload["datasets"]["realtime_watch"] = {
                "events_file": events_path.name,
                "current_file": current_path.name,
                "seen_file": seen_path.name,
                "event_columns": list(EVENT_COLUMNS),
                "current_columns": list(CURRENT_COLUMNS),
                "seen_columns": list(SEEN_COLUMNS),
                "target_unique_stocks": target_count,
                "unique_stocks_seen": len(seen),
                "unique_stocks_current": len(current_rows()),
                "target_exceeded": len(seen) > target_count,
                "snapshots": totals["snapshots"],
                "stock_update_events": totals["row_events"],
                "membership_exit_events": totals["membership_exits"],
                "startup_stagger_seconds": config["startup_stagger_seconds"],
                "capture_duration_seconds": args.duration,
                "views": [
                    {
                        "id": state["view"]["id"],
                        "name": state["view"]["name"],
                        "quota_type": state["view"]["quota_type"],
                        "metric_name": state["view"].get("metric_name", ""),
                        "sort_type": state["view"]["sort_type"],
                        "start": state["view"]["start"],
                        "requested_count": state["view"]["count"],
                        "filters": state["view"]["filters"],
                        "snapshots": state["snapshots"],
                        "stock_update_events": state["row_events"],
                        "server_total": state["last_total"],
                        **completed_views.get(state["view"]["id"], {}),
                    }
                    for state in states.values()
                ],
                "errors": list(errors),
                "status": "complete" if finished and not errors else ("partial" if finished else "running"),
                "note": "各筛选榜单使用独立 command 3004 Socket；当前列表按个股代码去重，历史出现数超过目标时继续完整记录。",
            }
            return payload

        def flush_state(*, finished: bool = False) -> None:
            write_csv(current_path, CURRENT_COLUMNS, current_rows())
            write_csv(seen_path, SEEN_COLUMNS, seen_rows())
            write_json(manifest_path, manifest_payload(finished=finished))

        def push_snapshot(view: dict[str, Any], snapshot: dict[str, Any]) -> None:
            view_id = view["id"]
            state = states[view_id]
            items = snapshot.get("items", [])
            indexes = [int(value) for value in snapshot.get("indexes", [])]
            response_count = int(snapshot.get("count") or view["count"])
            is_full = not indexes or len(indexes) == response_count
            if is_full:
                start = int(snapshot.get("start", view["start"]))
                positions = list(range(start, start + len(items)))
            elif len(indexes) == len(items):
                positions = indexes
            else:
                raise RuntimeError(
                    f"command 3004 view {view_id} delta contains {len(indexes)} indexes for {len(items)} rows"
                )
            received_at = str(snapshot.get("received_at") or datetime.now().astimezone().isoformat(timespec="milliseconds"))
            indexes_json = _json(indexes)
            days_json = _json(snapshot.get("days", []))
            headers_json = _json(snapshot.get("index_names", []))
            filters_json = _json(view["filters"])
            with lock:
                old_by_code: dict[str, tuple[int, dict[str, Any]]] = {}
                for old_position, old_slot in state["slots"].items():
                    old_code = str(old_slot["item"].get("stock_id", "")).strip()
                    if old_code and (old_code not in old_by_code or old_position < old_by_code[old_code][0]):
                        old_by_code[old_code] = (old_position, old_slot["item"])
                old_codes = set(old_by_code)
                if is_full:
                    state["slots"].clear()
                new_items: list[tuple[int, dict[str, Any]]] = []
                for position, item in zip(positions, items):
                    if not isinstance(item, dict):
                        continue
                    code = str(item.get("stock_id", "")).strip()
                    if not code:
                        continue
                    slot = {"item": item, "received_at": received_at, "timestamp": snapshot.get("timestamp", "")}
                    state["slots"][position] = slot
                    new_items.append((position, item))
                    name = str(item.get("stock_name", ""))
                    previous = seen.get(code)
                    if previous is None:
                        seen[code] = {"name": name, "first_seen": received_at, "last_seen": received_at, "view_ids": {view_id}}
                    else:
                        if name:
                            previous["name"] = name
                        previous["last_seen"] = received_at
                        previous["view_ids"].add(view_id)

                new_codes = {
                    str(slot["item"].get("stock_id", "")).strip()
                    for slot in state["slots"].values()
                    if str(slot["item"].get("stock_id", "")).strip()
                }
                state["snapshots"] += 1
                state["last_total"] = int(snapshot.get("total") or 0)
                totals["snapshots"] += 1
                update_type = "全量" if is_full else "增量"
                for position, item in new_items:
                    code = str(item.get("stock_id", "")).strip()
                    quotas = item.get("quotas", [])
                    previous_rank = old_by_code.get(code, (None, {}))[0]
                    if previous_rank is None:
                        change = "新入榜"
                    elif previous_rank != position:
                        change = "名次变化"
                    else:
                        change = "指标更新"
                    event_writer.writerow({
                        "采集时间": received_at,
                        "行情时间戳": snapshot.get("timestamp", ""),
                        "视图ID": view_id,
                        "视图名称": view["name"],
                        "指标名称": view.get("metric_name", ""),
                        "事件类型": "行情更新",
                        "更新类型": update_type,
                        "榜单变化": change,
                        "列表行索引": position,
                        "上一榜单名次": previous_rank + 1 if previous_rank is not None else "",
                        "榜单名次": position + 1,
                        "请求起始位置": snapshot.get("start", view["start"]),
                        "请求数量": snapshot.get("count", view["count"]),
                        "服务端总数": snapshot.get("total", ""),
                        "行情指标类型代码": snapshot.get("quota_type", view["quota_type"]),
                        "排序方式代码": snapshot.get("sort_type", view["sort_type"]),
                        "过滤条件_JSON": filters_json,
                        "交易日列表_JSON": days_json,
                        "表头名称列表_JSON": headers_json,
                        "增量行索引列表_JSON": indexes_json,
                        "个股代码": code,
                        "个股名称": item.get("stock_name", ""),
                        "最新价原始值": quotas[1] if isinstance(quotas, list) and len(quotas) > 1 else "",
                        "榜单指标原始值": _metric_value(item, view),
                        "行情指标原始值_JSON": _json(quotas),
                        "竞价扩展对象_JSON": _json(item.get("bid_quotas", {})),
                        "原始个股字段_JSON": _json(item),
                    })
                    state["row_events"] += 1
                    totals["row_events"] += 1
                exited_codes = old_codes - new_codes
                for code in sorted(exited_codes):
                    old_position, item = old_by_code[code]
                    quotas = item.get("quotas", [])
                    event_writer.writerow({
                        "采集时间": received_at,
                        "行情时间戳": snapshot.get("timestamp", ""),
                        "视图ID": view_id,
                        "视图名称": view["name"],
                        "指标名称": view.get("metric_name", ""),
                        "事件类型": "榜单成员退出",
                        "更新类型": update_type,
                        "榜单变化": "退出榜单",
                        "列表行索引": old_position,
                        "上一榜单名次": old_position + 1,
                        "请求起始位置": snapshot.get("start", view["start"]),
                        "请求数量": snapshot.get("count", view["count"]),
                        "服务端总数": snapshot.get("total", ""),
                        "行情指标类型代码": snapshot.get("quota_type", view["quota_type"]),
                        "排序方式代码": snapshot.get("sort_type", view["sort_type"]),
                        "过滤条件_JSON": filters_json,
                        "交易日列表_JSON": days_json,
                        "表头名称列表_JSON": headers_json,
                        "增量行索引列表_JSON": indexes_json,
                        "个股代码": code,
                        "个股名称": item.get("stock_name", ""),
                        "最新价原始值": quotas[1] if isinstance(quotas, list) and len(quotas) > 1 else "",
                        "榜单指标原始值": _metric_value(item, view),
                        "行情指标原始值_JSON": _json(quotas),
                        "竞价扩展对象_JSON": _json(item.get("bid_quotas", {})),
                        "原始个股字段_JSON": _json(item),
                    })
                    totals["membership_exits"] += 1
                event_stream.flush()
                flush_state()

        def capture(view: dict[str, Any], order: int) -> tuple[str, dict[str, Any]] | None:
            if stop_event.wait(config["startup_stagger_seconds"] * order):
                return None
            view_raw_dir = raw_root / view["id"]
            filters = view["filters"]
            snapshots, metadata = fetch_realtime_stock_quotes(
                analysis_dir=analysis_dir,
                raw_dir=view_raw_dir,
                quota_type=view["quota_type"],
                sort_type=view["sort_type"],
                start=view["start"],
                count=view["count"],
                duration=args.duration,
                timeout=args.timeout,
                on_snapshot=lambda snapshot: push_snapshot(view, snapshot),
                collect_snapshots=False,
                stop_event=stop_event,
                **filters,
            )
            return view["id"], metadata

        interrupted = False
        with ThreadPoolExecutor(max_workers=len(views), thread_name_prefix="kaipanla-watch") as pool:
            futures = {pool.submit(capture, view, index): view for index, view in enumerate(views)}
            try:
                for future in as_completed(futures):
                    view = futures[future]
                    try:
                        result = future.result()
                        if result:
                            completed_views[result[0]] = result[1]
                    except InterruptedError as exc:
                        if not stop_event.is_set():
                            errors.append({"view_id": view["id"], "error": str(exc)})
                    except Exception as exc:
                        with lock:
                            errors.append({"view_id": view["id"], "error": str(exc)})
                        print(f"实时榜单 {view['name']} 失败：{exc}", flush=True)
            except KeyboardInterrupt:
                interrupted = True
                stop_event.set()
                for future in futures:
                    future.cancel()
                print("收到停止信号，正在关闭各榜单订阅并保存当前结果……", flush=True)
        flush_state(finished=True)

    total_slots = sum(view["count"] for view in views)
    print(
        f"实时多榜监听：{len(views)} 路订阅，配置名额合计 {total_slots}；"
        f"当前去重 {len(current_rows())} 只，盘中累计 {len(seen)} 只，"
        f"事件 {totals['row_events']} 条 → {events_path}",
        flush=True,
    )
    if not args.no_snapshot and not interrupted:
        from .sync import _snapshot

        snapshot_path = _snapshot(output_dir, Path(args.snapshots_dir or Path(args.workspace_root) / "data" / "kaipanla" / "snapshots"), now)
        print(f"快照：{snapshot_path}", flush=True)
    if interrupted:
        return 130
    return 1 if errors else 0


def _metric_value(item: Mapping[str, Any], view: Mapping[str, Any]) -> Any:
    position = view.get("array_position")
    quotas = item.get("quotas", [])
    if position is not None and isinstance(quotas, list) and len(quotas) > int(position):
        return quotas[int(position)]
    return ""


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
