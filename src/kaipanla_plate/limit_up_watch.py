"""Capture live limit-up and broken-board ladders from APK Socket commands 2120/2121."""

from __future__ import annotations

import csv
import json
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping

from .challenge import BUNDLED_ANALYSIS_DIR, fetch_limit_up_ladder
from .schema import SCHEMA_VERSION, read_json, write_csv, write_json


BUNDLED_LADDER_CONFIG = BUNDLED_ANALYSIS_DIR / "limit_up_ladders.json"
DEFAULT_NAMES = {
    2120: {
        1: "今日首板涨停", 2: "今日二板涨停", 3: "今日三板涨停",
        4: "今日四板涨停", 5: "今日更高板涨停",
    },
    2121: {
        1: "今日首板破板", 2: "今日二板破板", 3: "今日三板破板",
        4: "今日四板破板", 5: "今日更高板破板",
    },
}
EVENT_COLUMNS = (
    "采集时间", "行情日期", "CommandID", "PidType", "梯队名称", "事件类型", "更新类型", "榜单变化",
    "列表行索引", "上一名次", "当前名次", "服务端总数", "排序指标代码", "排序方式代码",
    "个股代码", "个股名称", "现价原始值", "涨幅原始值", "涨停时间戳", "涨停原因",
    "涨停原因连板数", "标签代码", "状态代码", "涨停状态文本", "主力净额原始值",
    "主力买入原始值", "主力卖出原始值", "涨停成交额原始值", "最大涨停成交额原始值",
    "总成交额原始值", "所属概念板块", "振幅原始值", "实际流通市值原始值",
    "换手率原始值", "增量行索引_JSON", "原始个股字段_JSON",
)
CURRENT_COLUMNS = (
    "个股代码", "个股名称", "最新价原始值", "涨幅原始值", "最后更新时间",
    "当前梯队PidType列表_JSON", "当前梯队榜单列表_JSON", "梯队成员关系_JSON", "原始个股字段_JSON",
)
SEEN_COLUMNS = (
    "个股代码", "个股名称", "首次出现时间", "最近出现时间", "当前梯队PidType列表_JSON",
    "历史梯队PidType列表_JSON", "当前梯队榜单列表_JSON", "历史梯队榜单列表_JSON",
)


def load_ladder_config(path: Path | None = None) -> dict[str, Any]:
    config_path = Path(path).resolve() if path else BUNDLED_LADDER_CONFIG
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"Could not read limit-up ladder config {config_path}: {exc}") from exc
    if not isinstance(config, dict) or config.get("version") != 1:
        raise ValueError("limit-up ladder config must be a JSON object with version=1")
    raw_views = config.get("views")
    if not isinstance(raw_views, list) or not raw_views:
        raise ValueError("limit-up ladder config must have a non-empty views array")
    views: list[dict[str, Any]] = []
    view_keys: set[tuple[int, int]] = set()
    for index, raw in enumerate(raw_views):
        if not isinstance(raw, dict):
            raise ValueError(f"views[{index}] must be an object")
        try:
            command_id = int(raw.get("command_id", 2120))
            pid_type = int(raw["pid_type"])
            order_type = int(raw.get("order_type", 4))
            sort_type = int(raw.get("sort_type", 0))
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"views[{index}] requires integer command_id/pid_type/order_type/sort_type") from exc
        view_key = (command_id, pid_type)
        if command_id not in (2120, 2121) or pid_type not in range(1, 6) or view_key in view_keys:
            raise ValueError(f"views[{index}] must use a unique command_id 2120/2121 and pid_type 1-5")
        if order_type < 0 or sort_type not in (0, 1):
            raise ValueError(f"views[{index}] requires order_type >= 0 and sort_type 0 or 1")
        view_keys.add(view_key)
        views.append({
            "command_id": command_id,
            "pid_type": pid_type,
            "name": str(raw.get("name") or DEFAULT_NAMES[command_id][pid_type]),
            "order_type": order_type,
            "sort_type": sort_type,
        })
    try:
        stagger = float(config.get("startup_stagger_seconds", 1.5))
    except (TypeError, ValueError) as exc:
        raise ValueError("startup_stagger_seconds must be numeric") from exc
    if stagger < 0:
        raise ValueError("startup_stagger_seconds cannot be negative")
    config["views"] = views
    config["startup_stagger_seconds"] = stagger
    return config


def run_limit_up_watch(
    *,
    args: Any,
    analysis_dir: Path | None,
    output_dir: Path,
    raw_dir: Path,
    snapshots_dir: Path,
    now: datetime,
    generated_at: str,
) -> int:
    config = load_ladder_config(getattr(args, "ladder_config", None))
    views = config["views"]
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_root = Path(raw_dir) / "limit_up_ladder"
    raw_root.mkdir(parents=True, exist_ok=True)
    events_path = output_dir / "limit_up_ladder_events.csv"
    current_path = output_dir / "limit_up_ladder_current.csv"
    seen_path = output_dir / "limit_up_ladder_seen.csv"
    manifest_path = output_dir / "manifest.json"
    lock = threading.RLock()
    stop_event = threading.Event()
    states = {
        (view["command_id"], view["pid_type"]): {
            "view": view, "slots": {}, "snapshots": 0, "events": 0, "total": 0,
        }
        for view in views
    }
    seen: dict[str, dict[str, Any]] = {}
    totals = {"snapshots": 0, "row_events": 0, "exit_events": 0}
    completed_views: dict[tuple[int, int], dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})

    with events_path.open("w", encoding="utf-8-sig", newline="") as event_stream:
        event_writer = csv.DictWriter(
            event_stream, fieldnames=list(EVENT_COLUMNS), extrasaction="ignore", lineterminator="\n",
        )
        event_writer.writeheader()
        event_stream.flush()

        def current_rows() -> list[dict[str, Any]]:
            by_code: dict[str, list[dict[str, Any]]] = {}
            for (command_id, pid_type), state in states.items():
                view = state["view"]
                for index, slot in sorted(state["slots"].items()):
                    item = slot["item"]
                    code = str(item.get("stock_id", "")).strip()
                    if not code:
                        continue
                    by_code.setdefault(code, []).append({
                        "command_id": command_id,
                        "pid_type": pid_type,
                        "name": view["name"],
                        "rank": index + 1,
                        "order_type": view["order_type"],
                        "sort_type": view["sort_type"],
                        "received_at": slot["received_at"],
                        "item": item,
                    })
            rows = []
            for code in sorted(by_code):
                memberships = sorted(
                    by_code[code], key=lambda row: (row["pid_type"], row["command_id"], row["rank"])
                )
                latest = max(memberships, key=lambda row: row["received_at"])
                item = latest["item"]
                rows.append({
                    "个股代码": code,
                    "个股名称": item.get("stock_name", ""),
                    "最新价原始值": item.get("price_raw", ""),
                    "涨幅原始值": item.get("increase", ""),
                    "最后更新时间": latest["received_at"],
                    "当前梯队PidType列表_JSON": _json(sorted({row["pid_type"] for row in memberships})),
                    "当前梯队榜单列表_JSON": _json([
                        {"command_id": row["command_id"], "pid_type": row["pid_type"]}
                        for row in memberships
                    ]),
                    "梯队成员关系_JSON": _json([
                        {
                            "command_id": row["command_id"], "pid_type": row["pid_type"],
                            "name": row["name"], "rank": row["rank"],
                            "order_type": row["order_type"], "sort_type": row["sort_type"],
                            "received_at": row["received_at"], "item": row["item"],
                        }
                        for row in memberships
                    ]),
                    "原始个股字段_JSON": _json(item),
                })
            return rows

        def active_memberships() -> dict[str, set[tuple[int, int]]]:
            result: dict[str, set[tuple[int, int]]] = {}
            for (command_id, pid_type), state in states.items():
                for slot in state["slots"].values():
                    code = str(slot["item"].get("stock_id", "")).strip()
                    if code:
                        result.setdefault(code, set()).add((command_id, pid_type))
            return result

        def seen_rows() -> list[dict[str, Any]]:
            active = active_memberships()
            rows = []
            for code in sorted(seen):
                value = seen[code]
                rows.append({
                    "个股代码": code,
                    "个股名称": value["name"],
                    "首次出现时间": value["first_seen"],
                    "最近出现时间": value["last_seen"],
                    "当前梯队PidType列表_JSON": _json(sorted({pid for _command, pid in active.get(code, set())})),
                    "历史梯队PidType列表_JSON": _json(sorted({pid for _command, pid in value["board_keys"]})),
                    "当前梯队榜单列表_JSON": _json([
                        {"command_id": command, "pid_type": pid}
                        for command, pid in sorted(active.get(code, set()))
                    ]),
                    "历史梯队榜单列表_JSON": _json([
                        {"command_id": command, "pid_type": pid}
                        for command, pid in sorted(value["board_keys"])
                    ]),
                })
            return rows

        def manifest_payload(finished: bool) -> dict[str, Any]:
            payload = dict(manifest)
            payload.setdefault("datasets", {})
            payload.update({
                "schema_version": SCHEMA_VERSION,
                "source": "Kaipanla APK",
                "generated_at": generated_at,
                "request_count": len(views),
                "command_ids": sorted({view["command_id"] for view in views}),
            })
            payload["datasets"]["limit_up_ladder"] = {
                "events_file": events_path.name,
                "current_file": current_path.name,
                "seen_file": seen_path.name,
                "event_columns": list(EVENT_COLUMNS),
                "current_columns": list(CURRENT_COLUMNS),
                "seen_columns": list(SEEN_COLUMNS),
                "snapshots": totals["snapshots"],
                "row_update_events": totals["row_events"],
                "membership_exit_events": totals["exit_events"],
                "unique_current_stocks": len(current_rows()),
                "unique_seen_stocks": len(seen),
                "startup_stagger_seconds": config["startup_stagger_seconds"],
                "capture_duration_seconds": args.duration,
                "views": [
                    {
                        "command_id": state["view"]["command_id"],
                        "pid_type": state["view"]["pid_type"],
                        "name": state["view"]["name"],
                        "order_type": state["view"]["order_type"],
                        "sort_type": state["view"]["sort_type"],
                        "snapshots": state["snapshots"],
                        "row_update_events": state["events"],
                        "server_total": state["total"],
                        **completed_views.get(
                            (state["view"]["command_id"], state["view"]["pid_type"]), {}
                        ),
                    }
                    for state in states.values()
                ],
                "errors": list(errors),
                "status": "complete" if finished and not errors else ("partial" if finished else "running"),
                "note": "Each command_id/PidType pair uses its own persistent Socket; row indexes are applied as incremental updates.",
            }
            return payload

        def flush_state(finished: bool = False) -> None:
            write_csv(current_path, CURRENT_COLUMNS, current_rows())
            write_csv(seen_path, SEEN_COLUMNS, seen_rows())
            write_json(manifest_path, manifest_payload(finished))

        def push_snapshot(view: dict[str, Any], snapshot: dict[str, Any]) -> None:
            command_id = view["command_id"]
            pid_type = view["pid_type"]
            state = states[(command_id, pid_type)]
            items = snapshot.get("items", [])
            indexes = [int(value) for value in snapshot.get("indexes", [])]
            is_full = not indexes
            if is_full:
                positions = list(range(len(items)))
            elif len(indexes) == len(items):
                positions = indexes
            else:
                raise RuntimeError(
                    f"command {command_id} pidType={pid_type} delta has {len(indexes)} indexes for {len(items)} items"
                )
            received_at = str(snapshot.get("received_at") or datetime.now().astimezone().isoformat(timespec="milliseconds"))
            indexes_json = _json(indexes)
            with lock:
                old_by_code: dict[str, tuple[int, dict[str, Any]]] = {}
                for position, slot in state["slots"].items():
                    code = str(slot["item"].get("stock_id", "")).strip()
                    if code and (code not in old_by_code or position < old_by_code[code][0]):
                        old_by_code[code] = (position, slot["item"])
                if is_full:
                    state["slots"].clear()
                old_codes = set(old_by_code)
                accepted: list[tuple[int, dict[str, Any]]] = []
                for position, item in zip(positions, items):
                    if not isinstance(item, dict):
                        continue
                    code = str(item.get("stock_id", "")).strip()
                    if not code:
                        continue
                    state["slots"][position] = {"item": item, "received_at": received_at}
                    accepted.append((position, item))
                    record = seen.get(code)
                    name = str(item.get("stock_name", ""))
                    if record is None:
                        seen[code] = {"name": name, "first_seen": received_at,
                                      "last_seen": received_at, "board_keys": {(command_id, pid_type)}}
                    else:
                        if name:
                            record["name"] = name
                        record["last_seen"] = received_at
                        record["board_keys"].add((command_id, pid_type))
                new_codes = {
                    str(slot["item"].get("stock_id", "")).strip()
                    for slot in state["slots"].values()
                    if str(slot["item"].get("stock_id", "")).strip()
                }
                update_type = "全量" if is_full else "增量"
                state["snapshots"] += 1
                state["total"] = int(snapshot.get("total", 0))
                totals["snapshots"] += 1
                for position, item in accepted:
                    code = str(item.get("stock_id", "")).strip()
                    previous = old_by_code.get(code)
                    previous_rank = previous[0] + 1 if previous else ""
                    change = "新入榜" if previous is None else ("名次变化" if previous[0] != position else "行情更新")
                    event_writer.writerow(_event_row(view, snapshot, item, received_at, update_type,
                                                     change, position, previous_rank, position + 1, indexes_json))
                    state["events"] += 1
                    totals["row_events"] += 1
                for code in sorted(old_codes - new_codes):
                    position, item = old_by_code[code]
                    event_writer.writerow(_event_row(view, snapshot, item, received_at, update_type,
                                                     "退出梯队", position, position + 1, "", indexes_json,
                                                     event_type="梯队成员退出"))
                    totals["exit_events"] += 1
                event_stream.flush()
                flush_state()

        def capture(view: dict[str, Any], ordinal: int):
            if stop_event.wait(config["startup_stagger_seconds"] * ordinal):
                return None
            snapshots, metadata = fetch_limit_up_ladder(
                analysis_dir=analysis_dir,
                raw_dir=raw_root / f"command_{view['command_id']}" / f"pid_type_{view['pid_type']}",
                command_id=view["command_id"],
                pid_type=view["pid_type"],
                order_type=view["order_type"],
                sort_type=view["sort_type"],
                duration=args.duration,
                timeout=args.timeout,
                on_snapshot=lambda snapshot: push_snapshot(view, snapshot),
                collect_snapshots=False,
                stop_event=stop_event,
            )
            return (view["command_id"], view["pid_type"]), metadata

        interrupted = False
        with ThreadPoolExecutor(max_workers=len(views), thread_name_prefix="kaipanla-ladder") as pool:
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
                            errors.append({"command_id": str(view["command_id"]),
                                           "pid_type": str(view["pid_type"]), "error": str(exc)})
                    except Exception as exc:
                        if interrupted and future.cancelled():
                            continue
                        with lock:
                            errors.append({"command_id": str(view["command_id"]),
                                           "pid_type": str(view["pid_type"]), "error": str(exc)})
                        print(f"{view['name']} (command {view['command_id']}) 失败：{exc}", flush=True)
            except KeyboardInterrupt:
                interrupted = True
                stop_event.set()
                for future in futures:
                    future.cancel()
                print("收到停止信号，正在关闭连板梯队订阅并保存当前结果……", flush=True)
        flush_state(finished=True)

    print(
        f"连板梯队监听：{len(views)} 路 command 2120/2121 订阅，当前去重 {len(current_rows())} 只，"
        f"盘中累计 {len(seen)} 只，事件 {totals['row_events']} 条 → {events_path}",
        flush=True,
    )
    if not args.no_snapshot and not interrupted:
        from .sync import _snapshot

        snapshot_path = _snapshot(output_dir, snapshots_dir, now)
        print(f"快照：{snapshot_path}", flush=True)
    if interrupted:
        return 130
    return 1 if errors else 0


def _event_row(
    view: Mapping[str, Any], snapshot: Mapping[str, Any], item: Mapping[str, Any],
    received_at: str, update_type: str, change: str, position: int,
    previous_rank: Any, current_rank: Any, indexes_json: str,
    event_type: str = "行情更新",
) -> dict[str, Any]:
    return {
        "采集时间": received_at,
        "行情日期": snapshot.get("day", ""),
        "CommandID": view["command_id"],
        "PidType": view["pid_type"],
        "梯队名称": view["name"],
        "事件类型": event_type,
        "更新类型": update_type,
        "榜单变化": change,
        "列表行索引": position,
        "上一名次": previous_rank,
        "当前名次": current_rank,
        "服务端总数": snapshot.get("total", ""),
        "排序指标代码": snapshot.get("order_type", view["order_type"]),
        "排序方式代码": snapshot.get("sort_type", view["sort_type"]),
        "个股代码": item.get("stock_id", ""),
        "个股名称": item.get("stock_name", ""),
        "现价原始值": item.get("price_raw", ""),
        "涨幅原始值": item.get("increase", ""),
        "涨停时间戳": item.get("zt_time", ""),
        "涨停原因": item.get("zt_reason", ""),
        "涨停原因连板数": item.get("zt_reason_count", ""),
        "标签代码": item.get("tag", ""),
        "状态代码": item.get("state", ""),
        "涨停状态文本": item.get("zt_state", ""),
        "主力净额原始值": item.get("main_net_amount", ""),
        "主力买入原始值": item.get("main_buy", ""),
        "主力卖出原始值": item.get("main_sell", ""),
        "涨停成交额原始值": item.get("zt_turnover", ""),
        "最大涨停成交额原始值": item.get("zt_max_turnover", ""),
        "总成交额原始值": item.get("total_turnover", ""),
        "所属概念板块": item.get("plate", ""),
        "振幅原始值": item.get("amplitude", ""),
        "实际流通市值原始值": item.get("real_circulation", ""),
        "换手率原始值": item.get("turnover_rate", ""),
        "增量行索引_JSON": indexes_json,
        "原始个股字段_JSON": _json(item),
    }


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
