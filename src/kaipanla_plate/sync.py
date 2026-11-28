"""Orchestrate normalized Kaipanla board, hierarchy and membership updates."""

from __future__ import annotations

import csv
import json
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .challenge import (
    fetch_realtime_stock_quotes,
    fetch_socket_hierarchy,
    fetch_socket_stock_boards,
)
from .client import APIResponseError, KaipanlaClient
from .schema import (
    BOARD_COLUMNS,
    HIERARCHY_COLUMNS,
    MEMBERSHIP_COLUMNS,
    REALTIME_STOCK_COLUMNS,
    SCHEMA_VERSION,
    STOCK_BOARDS_COLUMNS,
    read_json,
    write_csv,
    write_json,
)


SHANGHAI = timezone(timedelta(hours=8))


def run_sync(args: Any) -> int:
    workspace = Path(args.workspace_root).resolve()
    output_dir = Path(args.output_dir or workspace / "data" / "kaipanla" / "latest").resolve()
    raw_dir = Path(args.raw_dir or workspace / "data" / "kaipanla" / "raw").resolve()
    snapshots_dir = Path(args.snapshots_dir or workspace / "data" / "kaipanla" / "snapshots").resolve()
    analysis_dir = Path(args.analysis_dir).resolve() if args.analysis_dir else None
    now = datetime.now(SHANGHAI)
    generated_at = now.isoformat(timespec="seconds")

    if args.dataset == "realtime-stocks":
        return _sync_realtime_stocks(
            args=args,
            analysis_dir=analysis_dir,
            output_dir=output_dir,
            raw_dir=raw_dir,
            snapshots_dir=snapshots_dir,
            now=now,
            generated_at=generated_at,
        )

    if args.dataset == "realtime-watch":
        from .realtime_watch import run_realtime_watch

        return run_realtime_watch(
            args=args,
            analysis_dir=analysis_dir,
            output_dir=output_dir,
            raw_dir=raw_dir,
            snapshots_dir=snapshots_dir,
            now=now,
            generated_at=generated_at,
        )

    if args.dataset == "auction-watch":
        from .auction_watch import run_auction_watch

        return run_auction_watch(
            args=args,
            analysis_dir=analysis_dir,
            output_dir=output_dir,
            raw_dir=raw_dir,
            snapshots_dir=snapshots_dir,
            now=now,
            generated_at=generated_at,
        )

    if args.dataset == "limit-up-watch":
        from .limit_up_watch import run_limit_up_watch

        return run_limit_up_watch(
            args=args,
            analysis_dir=analysis_dir,
            output_dir=output_dir,
            raw_dir=raw_dir,
            snapshots_dir=snapshots_dir,
            now=now,
            generated_at=generated_at,
        )

    if args.dataset == "stock-detail":
        from .stock_detail import run_stock_detail

        return run_stock_detail(
            args=args,
            analysis_dir=analysis_dir,
            output_dir=output_dir,
            raw_dir=raw_dir,
            snapshots_dir=snapshots_dir,
            now=now,
            generated_at=generated_at,
        )

    if args.dataset == "auction-history":
        from .auction_history import run_auction_history

        return run_auction_history(args)

    if args.dataset == "stock-tick-history":
        from .ticks import run_stock_tick_history

        return run_stock_tick_history(args)

    if args.dataset == "stock-tick-page":
        from .ticks import run_stock_tick_page

        return run_stock_tick_page(args)

    if args.dataset == "stock-boards":
        return _sync_stock_boards(
            stock_id=args.stock_code,
            analysis_dir=analysis_dir,
            output_dir=output_dir,
            raw_dir=raw_dir,
            snapshots_dir=snapshots_dir,
            timeout=args.timeout,
            now=now,
            generated_at=generated_at,
            no_snapshot=args.no_snapshot,
        )

    client = KaipanlaClient(interval=args.interval, timeout=args.timeout, retries=args.retries)
    boards = client.fetch_boards()
    output_dir.mkdir(parents=True, exist_ok=True)
    boards_path = output_dir / "boards.csv"
    board_count = write_csv(boards_path, BOARD_COLUMNS, boards)
    manifest_path = output_dir / "manifest.json"
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})
    manifest.update(
        {
            "schema_version": SCHEMA_VERSION,
            "source": "Kaipanla",
            "generated_at": generated_at,
        }
    )
    manifest["datasets"]["boards"] = {
        "file": "boards.csv",
        "columns": list(BOARD_COLUMNS),
        "rows": board_count,
        "fetched_at": generated_at,
        "endpoint": "Stock/GetSrarchStockMess",
    }
    write_json(manifest_path, manifest)
    print(f"板块目录：{board_count} 条 → {boards_path}", flush=True)

    if args.dataset in ("all", "hierarchy"):
        hierarchy_path = output_dir / "board_hierarchy.csv"
        hierarchy, hierarchy_date, hierarchy_info = fetch_socket_hierarchy(
            analysis_dir=analysis_dir,
            raw_dir=raw_dir,
            boards=boards,
            timeout=args.timeout,
        )
        hierarchy_count = write_csv(hierarchy_path, HIERARCHY_COLUMNS, hierarchy)
        child_rows = [row for row in hierarchy if row["父板块代码"]]
        children_path = output_dir / "board_children.csv"
        children_count = write_csv(children_path, HIERARCHY_COLUMNS, child_rows)
        manifest["datasets"]["hierarchy"] = {
            "file": "board_hierarchy.csv",
            "children_file": "board_children.csv",
            "columns": list(HIERARCHY_COLUMNS),
            "rows": hierarchy_count,
            "children_rows": children_count,
            "data_date": hierarchy_date,
            "fetched_at": generated_at,
            "endpoint": "APK guest Socket command 2301 → Kaipanla plate CDN",
            **hierarchy_info,
        }
        write_json(manifest_path, manifest)
        print(
            f"板块层级：{hierarchy_count} 条，子板块 {children_count} 条，"
            f"数据日 {hierarchy_date}",
            flush=True,
        )

    if args.dataset in ("all", "memberships"):
        completed, errors, checkpoint_path = _fetch_memberships(
            client=client,
            boards=boards,
            raw_dir=raw_dir,
            restart=args.restart_memberships,
        )
        if errors:
            error_path = output_dir / "stock_board_errors.csv"
            write_csv(
                error_path,
                ("板块代码", "错误说明"),
                ({"板块代码": code, "错误说明": error} for code, error in errors),
            )
            manifest["datasets"]["memberships"] = {
                "status": "partial" if completed else "failed",
                "completed_boards": len(completed),
                "total_boards": len(boards),
                "errors_file": error_path.name,
                "checkpoint_file": str(checkpoint_path),
                "fetched_at": generated_at,
                "endpoint": "ZhiShuRanking/ZhiShuStockList_W8",
            }
            write_json(manifest_path, manifest)
            print(
                f"成分股抓取未完成：{len(errors)} 个板块失败；"
                f"重跑命令会从检查点续取。错误表：{error_path}",
                flush=True,
            )
            return 1

        rows = _membership_rows(completed)
        membership_path = output_dir / "stock_board.csv"
        row_count = write_csv(membership_path, MEMBERSHIP_COLUMNS, rows)
        dates = sorted(
            {
                date
                for result in completed.values()
                for date in result.get("数据日期", [])
            }
        )
        manifest["datasets"]["memberships"] = {
            "file": "stock_board.csv",
            "columns": list(MEMBERSHIP_COLUMNS),
            "rows": row_count,
            "unique_stocks": len({row["个股代码"] for row in rows}),
            "boards_with_members": sum(bool(result["成分股"]) for result in completed.values()),
            "empty_boards": sum(not result["成分股"] for result in completed.values()),
            "data_dates": dates,
            "fetched_at": generated_at,
            "endpoint": "ZhiShuRanking/ZhiShuStockList_W8",
            "request_interval_seconds": args.interval,
        }
        error_path = output_dir / "stock_board_errors.csv"
        error_path.unlink(missing_ok=True)
        checkpoint_path.unlink(missing_ok=True)
        write_json(manifest_path, manifest)
        print(f"个股—板块关系：{row_count} 条 → {membership_path}; dates={dates}", flush=True)

    manifest["request_count"] = client.request_count
    manifest["generated_at"] = generated_at
    write_json(manifest_path, manifest)
    if not args.no_snapshot:
        snapshot_path = _snapshot(output_dir, snapshots_dir, now)
        print(f"快照：{snapshot_path}", flush=True)
    return 0


def _sync_realtime_stocks(
    *,
    args: Any,
    analysis_dir: Path | None,
    output_dir: Path,
    raw_dir: Path,
    snapshots_dir: Path,
    now: datetime,
    generated_at: str,
) -> int:
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / "realtime_stock_quotes.csv"
    latest_path = output_dir / "realtime_stock_quotes_latest.csv"
    params = {
        "quota_type": args.quota_type,
        "sort_type": args.sort_type,
        "limit_type": args.limit_type,
        "start": args.start,
        "count": args.count,
        "cx_type": args.cx_type,
        "st_type": args.st_type,
        "zb_type": args.zb_type,
        "cyb_type": args.cyb_type,
        "kcb_type": args.kcb_type,
        "bjs_type": args.bjs_type,
        "index_type": args.index_type,
    }
    params_json = json.dumps(params, ensure_ascii=False, separators=(",", ":"))
    latest_by_index: dict[int, dict[str, Any]] = {}
    event_row_count = 0
    event_stream = output_path.open("w", encoding="utf-8-sig", newline="")
    event_writer = csv.DictWriter(
        event_stream,
        fieldnames=list(REALTIME_STOCK_COLUMNS),
        extrasaction="ignore",
        lineterminator="\n",
    )
    event_writer.writeheader()
    event_stream.flush()

    def accept_snapshot(snapshot: dict[str, Any]) -> None:
        nonlocal event_row_count
        items = snapshot.get("items", [])
        indexes = [int(value) for value in snapshot.get("indexes", [])]
        response_count = int(snapshot.get("count") or args.count)
        is_full = not indexes or len(indexes) == response_count
        if is_full:
            positions = list(range(int(snapshot.get("start", args.start)),
                                   int(snapshot.get("start", args.start)) + len(items)))
        else:
            if len(indexes) != len(items):
                raise RuntimeError(
                    f"command 3004 delta has {len(indexes)} row indexes for {len(items)} items"
                )
            positions = indexes

        snapshot_rows: list[dict[str, Any]] = []
        for position, item in zip(positions, items):
            quotas = item.get("quotas", [])
            snapshot_rows.append({
                "采集时间": snapshot.get("received_at", ""),
                "行情时间戳": snapshot.get("timestamp", ""),
                "更新类型": "全量" if is_full else "增量",
                "列表行索引": position,
                "交易日列表_JSON": json.dumps(snapshot.get("days", []), ensure_ascii=False),
                "列表起始位置": snapshot.get("start", args.start),
                "本页数量": len(items),
                "服务端总数": snapshot.get("total", ""),
                "行情指标类型代码": snapshot.get("quota_type", args.quota_type),
                "排序方式代码": snapshot.get("sort_type", args.sort_type),
                "列表过滤类型代码": snapshot.get("limit_type", args.limit_type),
                "请求参数_JSON": params_json,
                "个股代码": item.get("stock_id", ""),
                "个股名称": item.get("stock_name", ""),
                "停牌状态码": item.get("status", ""),
                "股票标签原文": item.get("stock_tag", ""),
                "融资标签代码": item.get("financing_tag", ""),
                "连板标签原文": item.get("lt_tag", ""),
                "科创标签原文": item.get("kcb_tag", ""),
                "新股标签原文": item.get("xh_tag", ""),
                "特殊标签原文": item.get("ts_tag", ""),
                "可转债标签代码": item.get("kzz_tag", ""),
                "警示标签原文": item.get("warn_tag", ""),
                "资讯标签原文": item.get("news_flash_tag", ""),
                "指数贡献度原始值": item.get("index_contribution", ""),
                "最新价原始值": quotas[1] if len(quotas) > 1 else "",
                "竞价量比原始值": quotas[34] if len(quotas) > 34 else "",
                "竞价金额原始值": quotas[35] if len(quotas) > 35 else "",
                "竞价涨幅原始值": quotas[36] if len(quotas) > 36 else "",
                "表头名称列表_JSON": json.dumps(snapshot.get("index_names", []), ensure_ascii=False),
                "增量行索引列表_JSON": json.dumps(indexes, ensure_ascii=False),
                "行情指标原始值_JSON": json.dumps(quotas, ensure_ascii=False),
                "可转债指标原始值_JSON": json.dumps(item.get("kzz_quotas", []), ensure_ascii=False),
                "特色指标原始值_JSON": json.dumps(item.get("featured_quotas", []), ensure_ascii=False),
                "竞价扩展对象_JSON": json.dumps(item.get("bid_quotas", {}), ensure_ascii=False),
                "竞价扩展对象原始值_HEX": item.get("bid_quotas_raw_hex", ""),
                "原始个股字段_JSON": json.dumps(item, ensure_ascii=False, separators=(",", ":")),
            })

        if is_full:
            latest_by_index.clear()
        for row in snapshot_rows:
            event_writer.writerow(row)
            latest_by_index[int(row["列表行索引"])] = row
            event_row_count += 1
        event_stream.flush()
        # Consumers can read the append-only event file during capture; this
        # atomically replaced file is the latest materialized page state.
        write_csv(latest_path, REALTIME_STOCK_COLUMNS,
                  (latest_by_index[index] for index in sorted(latest_by_index)))

    try:
        snapshots, metadata = fetch_realtime_stock_quotes(
            analysis_dir=analysis_dir,
            raw_dir=raw_dir,
            quota_type=args.quota_type,
            sort_type=args.sort_type,
            limit_type=args.limit_type,
            start=args.start,
            count=args.count,
            cx_type=args.cx_type,
            st_type=args.st_type,
            zb_type=args.zb_type,
            cyb_type=args.cyb_type,
            kcb_type=args.kcb_type,
            bjs_type=args.bjs_type,
            index_type=args.index_type,
            duration=args.duration,
            timeout=args.timeout,
            on_snapshot=accept_snapshot,
            collect_snapshots=False,
        )
        # Retain compatibility with test doubles or alternate implementations
        # that return snapshots without invoking the streaming callback.
        if not event_row_count:
            for snapshot in snapshots:
                accept_snapshot(snapshot)
    finally:
        event_stream.close()

    row_count = event_row_count
    manifest_path = output_dir / "manifest.json"
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})
    manifest.update({
        "schema_version": SCHEMA_VERSION,
        "source": "Kaipanla APK",
        "generated_at": generated_at,
        "request_count": 1,
    })
    manifest["datasets"]["realtime_stocks"] = {
        "file": output_path.name,
        "columns": list(REALTIME_STOCK_COLUMNS),
        "rows": row_count,
        "snapshots": metadata["snapshot_count"],
        "connection_generations": metadata.get("connection_generations", []),
        "reconnect_count": metadata.get("reconnect_count", 0),
        "fetched_at": metadata["captured_at"],
        "endpoint": metadata["source"],
        "request_params": metadata["request_params"],
        "start": metadata["start"],
        "requested_count": metadata["requested_count"],
        "server_total": metadata["server_total"],
        "capture_duration_seconds": metadata["duration_seconds"],
        "raw_file": metadata["raw_file"],
        "diagnostics_file": metadata.get("diagnostics_file", ""),
        "live_state_file": latest_path.name,
        "live_state_rows": len(latest_by_index),
        "data_note": "行情与指标数组按 APK 原始字符串保留；表头名/索引随动态配置变化。",
    }
    write_json(manifest_path, manifest)
    print(
        f"个股实时行情：{row_count} 条推送行，{metadata['snapshot_count']} 个推送快照 "
        f"→ {output_path}",
        flush=True,
    )
    if not args.no_snapshot:
        snapshot_path = _snapshot(output_dir, snapshots_dir, now)
        print(f"快照：{snapshot_path}", flush=True)
    return 0


def _sync_stock_boards(
    stock_id: str,
    analysis_dir: Path | None,
    output_dir: Path,
    raw_dir: Path,
    snapshots_dir: Path,
    timeout: float,
    now: datetime,
    generated_at: str,
    no_snapshot: bool,
) -> int:
    payload, metadata = fetch_socket_stock_boards(
        analysis_dir=analysis_dir,
        raw_dir=raw_dir,
        stock_id=stock_id,
        timeout=timeout,
    )
    stock_name = _lookup_stock_name(output_dir / "stock_board.csv", stock_id)
    unique: dict[tuple[str, str], dict[str, str]] = {}
    captured_at = metadata["captured_at"]
    for item in payload.get("items", []):
        plate_id = str(item.get("plate_id", "")).strip()
        plate_name = str(item.get("plate_name", "")).strip()
        if not plate_id or not plate_name:
            continue
        relation_type = str(item.get("relation_type_code", 0))
        unique[(plate_id, relation_type)] = {
            "个股代码": stock_id,
            "个股名称": stock_name,
            "板块代码": plate_id,
            "板块名称": plate_name,
            "板块涨跌幅原始值": _format_number(item.get("plate_inc_rate", 0)),
            "展示个股代码": str(item.get("stock_id", "")).strip(),
            "展示个股名称": str(item.get("stock_name", "")).strip(),
            "展示个股涨跌幅原始值": _format_number(item.get("stock_inc_rate", 0)),
            "关联类型代码": relation_type,
            "采集时间": captured_at,
        }
    rows = sorted(unique.values(), key=lambda row: (row["板块代码"], row["关联类型代码"]))
    output_dir.mkdir(parents=True, exist_ok=True)
    raw_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = output_dir / "manifest.json"
    manifest = read_json(manifest_path)
    manifest.setdefault("datasets", {})
    manifest.update(
        {
            "schema_version": SCHEMA_VERSION,
            "source": "Kaipanla",
            "generated_at": generated_at,
        }
    )

    dataset = manifest["datasets"].setdefault(
        "stock_boards",
        {
            "file_pattern": "stock_boards_<个股代码>.csv",
            "columns": list(STOCK_BOARDS_COLUMNS),
            "endpoint": metadata["source"],
            "stocks": {},
        },
    )
    stock_queries = dataset.setdefault("stocks", {})
    query = {
        "stock_id": stock_id,
        "rows": len(rows),
        "captured_at": captured_at,
        "max_size": metadata["max_size"],
        "indexes": metadata["indexes"],
        "is_full_snapshot": metadata["is_full_snapshot"],
        "raw_file": metadata["raw_file"],
    }
    if metadata["is_full_snapshot"]:
        target = output_dir / f"stock_boards_{stock_id}.csv"
        write_csv(target, STOCK_BOARDS_COLUMNS, rows)
        query.update({"status": "complete", "file": target.name})
        print(f"个股关联板块：{stock_id}，{len(rows)} 条 → {target}", flush=True)
    else:
        stamp = now.strftime("%Y%m%d_%H%M%S_%f")
        partial = raw_dir / f"stock_boards_{stock_id}_partial_{stamp}.csv"
        write_csv(partial, STOCK_BOARDS_COLUMNS, rows)
        query.update({"status": "partial", "partial_file": str(partial)})
        stock_queries[stock_id] = query
        write_json(manifest_path, manifest)
        print(
            f"Kaipanla 返回了增量索引，无法确认 {stock_id} 的完整板块列表；"
            f"部分数据已保存到 {partial}，未覆盖 latest 中已有的完整结果。",
            flush=True,
        )
        return 1

    stock_queries[stock_id] = query
    write_json(manifest_path, manifest)
    if not no_snapshot:
        snapshot_path = _snapshot(output_dir, snapshots_dir, now)
        print(f"快照：{snapshot_path}", flush=True)
    return 0


def _format_number(value: Any) -> str:
    try:
        return format(float(value), ".9g")
    except (TypeError, ValueError):
        return ""


def _lookup_stock_name(path: Path, stock_id: str) -> str:
    if not path.is_file():
        return ""
    with path.open("r", encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            if str(row.get("个股代码", "")).strip() == stock_id:
                return str(row.get("个股名称", "")).strip()
    return ""


def _fetch_memberships(client, boards, raw_dir: Path, restart: bool):
    checkpoint_dir = raw_dir / "checkpoints"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    run_date = datetime.now(SHANGHAI).date().isoformat()
    checkpoint_path = checkpoint_dir / f"stock_board_{run_date}.jsonl"
    if restart:
        checkpoint_path.unlink(missing_ok=True)
    completed = _read_checkpoint(checkpoint_path)
    current_ids = {row["板块代码"] for row in boards}
    completed = {code: value for code, value in completed.items() if code in current_ids}
    _rewrite_checkpoint(checkpoint_path, completed)
    errors: list[tuple[str, str]] = []
    total = len(boards)

    with checkpoint_path.open("a", encoding="utf-8", newline="\n") as checkpoint:
        for index, board in enumerate(boards, start=1):
            board_id = board["板块代码"]
            if board_id in completed:
                completed[board_id]["板块名称"] = board["板块名称"]
                continue
            try:
                result = client.fetch_board_members(board)
                completed[board_id] = result
                checkpoint.write(json.dumps(result, ensure_ascii=False) + "\n")
                checkpoint.flush()
            except Exception as exc:
                errors.append((board_id, str(exc)))
                print(f"板块 {board_id} 请求失败：{exc}", flush=True)
                # Endpoint-level errors apply to every board. Stop now instead
                # of issuing hundreds of identical, doomed requests.
                if isinstance(exc, APIResponseError) and exc.errcode in {"1001", "1020"}:
                    print("接口级错误，停止本轮成分股抓取以避免重复无效请求。", flush=True)
                    break
            if index % 25 == 0 or index == total:
                pairs = sum(len(value.get("成分股", [])) for value in completed.values())
                print(f"成分股进度：{index}/{total} 板块；已取 {pairs} 条", flush=True)
    return completed, errors, checkpoint_path


def _read_checkpoint(path: Path) -> dict[str, dict[str, Any]]:
    values: dict[str, dict[str, Any]] = {}
    if not path.exists():
        return values
    with path.open("r", encoding="utf-8") as stream:
        for line in stream:
            try:
                result = json.loads(line)
                board_id = str(result["板块代码"])
                if isinstance(result.get("成分股"), list):
                    values[board_id] = result
            except (json.JSONDecodeError, KeyError, TypeError):
                continue
    return values


def _rewrite_checkpoint(path: Path, values: dict[str, dict[str, Any]]) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        for board_id in sorted(values):
            stream.write(json.dumps(values[board_id], ensure_ascii=False) + "\n")
    temporary.replace(path)


def _membership_rows(completed: dict[str, dict[str, Any]]) -> list[dict[str, str]]:
    unique: dict[tuple[str, str], dict[str, str]] = {}
    for result in completed.values():
        dates = result.get("数据日期", [])
        data_date = str(dates[0]) if dates else ""
        for stock_id, stock_name in result.get("成分股", []):
            key = (str(stock_id), str(result["板块代码"]))
            unique[key] = {
                "个股代码": str(stock_id),
                "个股名称": str(stock_name),
                "板块代码": str(result["板块代码"]),
                "板块名称": str(result["板块名称"]),
                "数据日期": data_date,
            }
    return sorted(unique.values(), key=lambda row: (row["个股代码"], row["板块代码"]))


def _snapshot(output_dir: Path, snapshots_dir: Path, now: datetime) -> Path:
    stamp = now.strftime("%Y%m%d_%H%M%S%z")
    target = snapshots_dir / stamp
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        target = snapshots_dir / f"{stamp}_{time.time_ns()}"
    shutil.copytree(output_dir, target, ignore=shutil.ignore_patterns("*.tmp"))
    return target

