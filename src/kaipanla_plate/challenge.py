"""Run the APK's anonymous Kaipanla Socket challenge as one managed step."""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable


SHANGHAI = timezone(timedelta(hours=8))
BUNDLED_ANALYSIS_DIR = Path(__file__).resolve().parent / "_challenge"


def fetch_socket_hierarchy(
    analysis_dir: Path | None,
    raw_dir: Path,
    boards: list[dict[str, str]],
    timeout: float = 20.0,
) -> tuple[list[dict[str, str]], str, dict[str, Any]]:
    """Authenticate as the APK's anonymous guest and download its plate data.

    The existing low-level protocol driver performs TLS, challenge signing,
    AES-GCM framing and command 2301. Callers receive only normalized rows.
    """
    analysis_dir = Path(analysis_dir).resolve() if analysis_dir else BUNDLED_ANALYSIS_DIR
    raw_dir = Path(raw_dir).resolve()
    driver = analysis_dir / "native" / "kaipanla_guest_challenge.py"
    if not driver.is_file():
        raise FileNotFoundError(f"Kaipanla guest protocol driver not found: {driver}")
    raw_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="kaipanla-socket-") as temp_name:
        temp_dir = Path(temp_name)
        response_path = temp_dir / "guest_board_response.bin"
        socket_csv = temp_dir / "socket_hierarchy.csv"
        children_csv = temp_dir / "socket_children.csv"
        command = [
            sys.executable,
            str(driver),
            "--output",
            str(response_path),
            "--hierarchy-output",
            str(socket_csv),
            "--children-output",
            str(children_csv),
            "--timeout",
            str(timeout),
        ]
        completed = subprocess.run(
            command,
            cwd=str(analysis_dir),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        if completed.returncode:
            tail = "\n".join((completed.stdout + "\n" + completed.stderr).splitlines()[-30:])
            raise RuntimeError(f"Kaipanla guest challenge failed (exit {completed.returncode}):\n{tail}")

        data_files = list(temp_dir.glob("kaipanla_plate_*.data"))
        if len(data_files) != 1:
            raise RuntimeError(f"Expected one Kaipanla plate .data file, found {len(data_files)}")
        parser = _load_dataset_parser(driver)
        dataset_type, timestamp, socket_rows = parser(data_files[0].read_bytes())
        data_date = datetime.fromtimestamp(timestamp, SHANGHAI).date().isoformat()
        raw_path = raw_dir / f"plate_{timestamp}.data"
        if not raw_path.exists():
            shutil.copy2(data_files[0], raw_path)

    name_by_id = {row["板块代码"]: row["板块名称"] for row in boards}
    rows_by_id: dict[str, dict[str, str]] = {}
    for item in socket_rows:
        board_id = str(item.get("code", "")).strip()
        if not board_id:
            continue
        parent_id = str(item.get("parent_code", "")).strip()
        rows_by_id[board_id] = {
            "板块代码": board_id,
            "板块名称": name_by_id.get(board_id) or str(item.get("name", "")).strip(),
            "父板块代码": parent_id,
            "父板块名称": name_by_id.get(parent_id, "") if parent_id else "",
            "数据日期": data_date,
        }

    # Keep the public search directory complete even when the socket snapshot
    # does not yet contain the newest few board codes.
    merged = []
    for board in boards:
        board_id = board["板块代码"]
        row = rows_by_id.get(board_id)
        if row is None:
            row = {
                "板块代码": board_id,
                "板块名称": board["板块名称"],
                "父板块代码": "",
                "父板块名称": "",
                "数据日期": data_date,
            }
        merged.append(row)

    metadata = {
        "dataset_type": dataset_type,
        "timestamp": timestamp,
        "socket_rows": len(socket_rows),
        "resolved_rows": len(rows_by_id),
        "missing_parent_names": sum(
            bool(row["父板块代码"] and not row["父板块名称"]) for row in merged
        ),
        "raw_file": str(raw_path),
    }
    return merged, data_date, metadata


def fetch_socket_stock_boards(
    analysis_dir: Path | None,
    raw_dir: Path,
    stock_id: str,
    timeout: float = 20.0,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fetch one stock's related plates through the APK's native command 2010.

    ``stock_id`` is the Kaipanla six-character stock identifier. The function
    returns ``(payload, metadata)``; ``payload`` contains ``stock_id``, the
    ``items`` array, ``max_size`` and optional incremental ``indexes``. Raw
    frames are retained under ``raw_dir`` for inspection.
    """
    stock_id = str(stock_id).strip()
    if not stock_id or any(
        char not in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._-"
        for char in stock_id
    ):
        raise ValueError("stock_id must contain only letters, digits, dot, underscore or hyphen")
    analysis_dir = Path(analysis_dir).resolve() if analysis_dir else BUNDLED_ANALYSIS_DIR
    raw_dir = Path(raw_dir).resolve()
    driver = analysis_dir / "native" / "kaipanla_guest_challenge.py"
    if not driver.is_file():
        raise FileNotFoundError(f"Kaipanla guest protocol driver not found: {driver}")
    raw_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="kaipanla-stock-plates-") as temp_name:
        temp_dir = Path(temp_name)
        response_path = temp_dir / "stock_related_plates.bin"
        command = [
            sys.executable,
            str(driver),
            "--output",
            str(response_path),
            "--stock-id",
            stock_id,
            "--timeout",
            str(timeout),
        ]
        completed = subprocess.run(
            command,
            cwd=str(analysis_dir),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        if completed.returncode:
            tail = "\n".join((completed.stdout + "\n" + completed.stderr).splitlines()[-30:])
            raise RuntimeError(
                f"Kaipanla command 2010 failed (exit {completed.returncode}):\n{tail}"
            )
        if not response_path.is_file():
            raise RuntimeError("Kaipanla command 2010 returned no response payload")
        parser = _load_driver_module(driver).parse_stock_related_plate_response
        payload = parser(response_path.read_bytes())
        if payload.get("stock_id") and payload["stock_id"] != stock_id:
            raise RuntimeError(
                f"Kaipanla returned stock {payload['stock_id']} for requested {stock_id}"
            )
        captured_at = datetime.now(SHANGHAI)
        stamp = captured_at.strftime("%Y%m%d_%H%M%S_%f")
        raw_path = raw_dir / f"stock_related_plates_{stock_id}_{stamp}.bin"
        shutil.copy2(response_path, raw_path)

    payload["stock_id"] = payload.get("stock_id") or stock_id
    metadata = {
        "source": "APK Socket service SubStockRelatedPlateList, command 2010",
        "captured_at": captured_at.isoformat(timespec="seconds"),
        "raw_file": str(raw_path),
        "item_count": len(payload.get("items", [])),
        "max_size": payload.get("max_size", 0),
        "indexes": payload.get("indexes", []),
        "is_full_snapshot": not payload.get("indexes"),
    }
    return payload, metadata


def fetch_realtime_stock_quotes(
    analysis_dir: Path | None,
    raw_dir: Path,
    *,
    quota_type: int = 0,
    sort_type: int = 1,
    limit_type: int = 0,
    start: int = 0,
    count: int = 30,
    cx_type: int = 0,
    st_type: int = 0,
    zb_type: int = 0,
    cyb_type: int = 0,
    kcb_type: int = 0,
    bjs_type: int = 1,
    index_type: str = "",
    duration: float = 5.0,
    timeout: float = 30.0,
    on_snapshot: Callable[[dict[str, Any]], None] | None = None,
    collect_snapshots: bool = True,
    stop_event: Any | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Capture command 3004 live stock-list snapshots over one APK socket session.

    The server pushes updates on the subscription; this function does not poll
    or open a connection per row. ``duration=0`` returns after the first page.
    """
    if count < 1 or start < 0 or duration < 0 or timeout <= 0:
        raise ValueError("count must be positive; start/duration cannot be negative and timeout must be positive")
    analysis_dir = Path(analysis_dir).resolve() if analysis_dir else BUNDLED_ANALYSIS_DIR
    raw_dir = Path(raw_dir).resolve()
    driver = analysis_dir / "native" / "kaipanla_guest_challenge.py"
    if not driver.is_file():
        raise FileNotFoundError(f"Kaipanla guest protocol driver not found: {driver}")
    raw_dir.mkdir(parents=True, exist_ok=True)

    params = {
        "quota_type": quota_type, "sort_type": sort_type,
        "limit_type": limit_type, "start": start, "count": count,
        "cx_type": cx_type, "st_type": st_type, "zb_type": zb_type,
        "cyb_type": cyb_type, "kcb_type": kcb_type, "bjs_type": bjs_type,
        "index_type": index_type,
    }
    snapshot_count = row_count = 0
    connection_generations: set[int] = set()
    last_snapshot: dict[str, Any] | None = None
    with tempfile.TemporaryDirectory(prefix="kaipanla-realtime-stocks-") as temp_name:
        temp_dir = Path(temp_name)
        response_path = temp_dir / "realtime_stocks.jsonl"
        raw_frames_path = temp_dir / "realtime_stocks.frames"
        log_path = temp_dir / "capture.log"
        command = [
            sys.executable, str(driver),
            "--output", str(response_path),
            "--raw-output", str(raw_frames_path),
            "--realtime-stocks",
            "--timeout", str(timeout),
            "--duration", str(duration),
        ]
        for name, value in params.items():
            flag = "--" + name.replace("_", "-")
            command.extend((flag, str(value)))
        snapshots: list[dict[str, Any]] = []
        with log_path.open("wb") as log_stream:
            process = subprocess.Popen(
                command,
                cwd=str(analysis_dir),
                stdout=log_stream,
                stderr=subprocess.STDOUT,
            )
            response_stream = None
            try:
                line_number = 0
                while True:
                    if stop_event is not None and stop_event.is_set():
                        raise InterruptedError("live stock subscription was cancelled")
                    if response_path.is_file():
                        if response_stream is None:
                            response_stream = response_path.open("r", encoding="utf-8")
                        while True:
                            line = response_stream.readline()
                            if not line:
                                break
                            line_number += 1
                            if not line.strip():
                                continue
                            try:
                                snapshot = json.loads(line)
                            except ValueError as exc:
                                raise RuntimeError(
                                    f"Invalid command 3004 JSON snapshot at line {line_number}"
                                ) from exc
                            if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
                                raise RuntimeError(f"Malformed command 3004 snapshot at line {line_number}")
                            connection_generations.add(int(snapshot.get("connection_generation", 1)))
                            if on_snapshot is not None:
                                on_snapshot(snapshot)
                            if collect_snapshots:
                                snapshots.append(snapshot)
                            last_snapshot = snapshot
                            snapshot_count += 1
                            row_count += len(snapshot["items"])

                    return_code = process.poll()
                    if return_code is not None:
                        # Drain any final line written just before the process exited.
                        if response_stream is not None:
                            while True:
                                line = response_stream.readline()
                                if not line:
                                    break
                                line_number += 1
                                if not line.strip():
                                    continue
                                try:
                                    snapshot = json.loads(line)
                                except ValueError as exc:
                                    raise RuntimeError(
                                        f"Invalid command 3004 JSON snapshot at line {line_number}"
                                    ) from exc
                                if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
                                    raise RuntimeError(f"Malformed command 3004 snapshot at line {line_number}")
                                connection_generations.add(int(snapshot.get("connection_generation", 1)))
                                if on_snapshot is not None:
                                    on_snapshot(snapshot)
                                if collect_snapshots:
                                    snapshots.append(snapshot)
                                last_snapshot = snapshot
                                snapshot_count += 1
                                row_count += len(snapshot["items"])
                        break
                    time.sleep(0.1)
            except BaseException:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                raise
            finally:
                if response_stream is not None:
                    response_stream.close()

        if process.returncode:
            tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-30:]
            raise RuntimeError(
                f"Kaipanla command 3004 failed (exit {process.returncode}):\n" + "\n".join(tail)
            )
        if not snapshot_count:
            raise RuntimeError("Kaipanla command 3004 returned no snapshots")

        captured_at = datetime.now(SHANGHAI)
        stamp = captured_at.strftime("%Y%m%d_%H%M%S_%f")
        raw_path = raw_dir / f"realtime_stocks_{stamp}.frames"
        if raw_frames_path.is_file():
            shutil.copy2(raw_frames_path, raw_path)
        diagnostics_path = raw_dir / f"realtime_stocks_{stamp}.log"
        shutil.copy2(log_path, diagnostics_path)

    metadata = {
        "source": "APK guest Socket service SubRealtimeLHB, command 3004",
        "captured_at": captured_at.isoformat(timespec="seconds"),
        "snapshot_count": snapshot_count,
        "row_count": row_count,
        "connection_generations": sorted(connection_generations),
        "reconnect_count": max(0, len(connection_generations) - 1),
        "start": start,
        "requested_count": count,
        "server_total": last_snapshot.get("total", 0) if last_snapshot else 0,
        "request_params": params,
        "raw_file": str(raw_path) if raw_path.is_file() else "",
        "diagnostics_file": str(diagnostics_path),
        "duration_seconds": duration,
    }
    return snapshots, metadata


def fetch_auction_bidding(
    analysis_dir: Path | None,
    raw_dir: Path,
    *,
    order_type: int = 18,
    sort_type: int = 1,
    start: int = 0,
    count: int = 30,
    cx_type: int = 0,
    st_type: int = 0,
    zb_type: int = 0,
    cyb_type: int = 0,
    kcb_type: int = 0,
    duration: float = 5.0,
    timeout: float = 30.0,
    on_snapshot: Callable[[dict[str, Any]], None] | None = None,
    collect_snapshots: bool = True,
    stop_event: Any | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Capture APK command 2103 pushes for 打板 → 竞价 on one guest Socket.

    ``order_type=18`` sorts by 涨停委买额. ``sort_type`` is the APK's 0/1
    direction flag. The first page is requested once and later row changes are
    delivered by the same long-lived socket.
    """
    if order_type < 0 or sort_type not in (0, 1):
        raise ValueError("order_type must be non-negative and sort_type must be 0 or 1")
    if start < 0 or count < 1 or duration < 0 or timeout <= 0:
        raise ValueError("start must be non-negative; count positive; duration non-negative; timeout positive")
    filters = (cx_type, st_type, zb_type, cyb_type, kcb_type)
    if any(value not in (0, 1) for value in filters):
        raise ValueError("cx_type, st_type, zb_type, cyb_type, and kcb_type must be 0 or 1")

    analysis_dir = Path(analysis_dir).resolve() if analysis_dir else BUNDLED_ANALYSIS_DIR
    raw_dir = Path(raw_dir).resolve()
    driver = analysis_dir / "native" / "kaipanla_guest_challenge.py"
    if not driver.is_file():
        raise FileNotFoundError(f"Kaipanla guest protocol driver not found: {driver}")
    raw_dir.mkdir(parents=True, exist_ok=True)

    params = {
        "pid_type": 8,
        "order_type": order_type,
        "sort_type": sort_type,
        "start": start,
        "count": count,
        "cx_type": cx_type,
        "st_type": st_type,
        "zb_type": zb_type,
        "cyb_type": cyb_type,
        "kcb_type": kcb_type,
    }
    snapshots: list[dict[str, Any]] = []
    snapshot_count = row_count = 0
    connection_generations: set[int] = set()
    last_snapshot: dict[str, Any] | None = None
    raw_file = ""
    with tempfile.TemporaryDirectory(prefix="kaipanla-auction-bidding-") as temp_name:
        temp_dir = Path(temp_name)
        response_path = temp_dir / "auction_bidding.jsonl"
        raw_frames_path = temp_dir / "auction_bidding.frames"
        log_path = temp_dir / "capture.log"
        command = [
            sys.executable, str(driver),
            "--output", str(response_path),
            "--raw-output", str(raw_frames_path),
            "--auction-bidding",
            "--auction-order-type", str(order_type),
            "--sort-type", str(sort_type),
            "--start", str(start),
            "--count", str(count),
            "--cx-type", str(cx_type),
            "--st-type", str(st_type),
            "--zb-type", str(zb_type),
            "--cyb-type", str(cyb_type),
            "--kcb-type", str(kcb_type),
            "--timeout", str(timeout),
            "--duration", str(duration),
        ]
        with log_path.open("wb") as log_stream:
            process = subprocess.Popen(
                command, cwd=str(analysis_dir), stdout=log_stream, stderr=subprocess.STDOUT,
            )
            response_stream = None
            line_number = 0

            def consume(line: str) -> None:
                nonlocal line_number, snapshot_count, row_count, last_snapshot
                line_number += 1
                if not line.strip():
                    return
                try:
                    snapshot = json.loads(line)
                except ValueError as exc:
                    raise RuntimeError(f"Invalid command 2103 JSON snapshot at line {line_number}") from exc
                if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
                    raise RuntimeError(f"Malformed command 2103 snapshot at line {line_number}")
                connection_generations.add(int(snapshot.get("connection_generation", 1)))
                if int(snapshot.get("pid_type", 0)) != 8:
                    raise RuntimeError(f"command 2103 returned pidType={snapshot.get('pid_type')}, expected 8")
                returned_order = int(snapshot.get("order_type", 0))
                if returned_order not in (0, order_type):
                    raise RuntimeError(
                        f"command 2103 returned orderType={returned_order}, expected {order_type}"
                    )
                if on_snapshot is not None:
                    on_snapshot(snapshot)
                if collect_snapshots:
                    snapshots.append(snapshot)
                last_snapshot = snapshot
                snapshot_count += 1
                row_count += len(snapshot["items"])

            try:
                while True:
                    if stop_event is not None and stop_event.is_set():
                        raise InterruptedError("command 2103 auction subscription was cancelled")
                    if response_path.is_file():
                        if response_stream is None:
                            response_stream = response_path.open("r", encoding="utf-8")
                        while True:
                            line = response_stream.readline()
                            if not line:
                                break
                            consume(line)
                    return_code = process.poll()
                    if return_code is not None:
                        if response_stream is not None:
                            while True:
                                line = response_stream.readline()
                                if not line:
                                    break
                                consume(line)
                        break
                    time.sleep(0.1)
            except BaseException:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                raise
            finally:
                if response_stream is not None:
                    response_stream.close()

            if process.returncode:
                tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-30:]
                raise RuntimeError(
                    f"Kaipanla command 2103 failed (exit {process.returncode}):\n" + "\n".join(tail)
                )
            if not snapshot_count:
                raise RuntimeError("Kaipanla command 2103 returned no snapshots")
            captured_at = datetime.now(SHANGHAI)
            stamp = captured_at.strftime("%Y%m%d_%H%M%S_%f")
            raw_path = raw_dir / f"auction_bidding_{stamp}.frames"
            if raw_frames_path.is_file():
                shutil.copy2(raw_frames_path, raw_path)
                raw_file = str(raw_path)
            diagnostics_path = raw_dir / f"auction_bidding_{stamp}.log"
            shutil.copy2(log_path, diagnostics_path)

    metadata = {
        "source": "APK guest Socket service HQDaBan.SubDaBanStockList, command 2103",
        "captured_at": captured_at.isoformat(timespec="seconds"),
        "snapshot_count": snapshot_count,
        "row_count": row_count,
        "connection_generations": sorted(connection_generations),
        "reconnect_count": max(0, len(connection_generations) - 1),
        "pid_type": 8,
        "metric_name": "涨停委买额" if order_type == 18 else "",
        "request_params": params,
        "server_total": int(last_snapshot.get("max_size", 0)) if last_snapshot else 0,
        "data_day": str(last_snapshot.get("date", "")) if last_snapshot else "",
        "raw_file": raw_file,
        "diagnostics_file": str(diagnostics_path),
        "duration_seconds": duration,
    }
    return snapshots, metadata


def fetch_stock_detail(
    analysis_dir: Path | None,
    raw_dir: Path,
    stock_id: str,
    *,
    duration: float = 5.0,
    timeout: float = 30.0,
    kline_period: int = 1,
    kline_count: int = 120,
    on_update: Callable[[dict[str, Any]], None] | None = None,
    collect_updates: bool = True,
    stop_event: Any | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Subscribe to one stock's quote/detail streams over one guest Socket.

    Market updates arrive on commands 2005, 2010, 2011, 2015, 2001, 2002
    and 2400. Command 2402 requests historical K-line rows once on the same
    authenticated connection.
    """
    stock_id = str(stock_id).strip()
    if not stock_id or any(char not in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._-" for char in stock_id):
        raise ValueError("stock_id must contain only letters, digits, dot, underscore or hyphen")
    if duration < 0 or timeout <= 0 or kline_period < 1 or kline_count < 1:
        raise ValueError("duration cannot be negative; timeout, kline_period and kline_count must be positive")
    analysis_dir = Path(analysis_dir).resolve() if analysis_dir else BUNDLED_ANALYSIS_DIR
    raw_dir = Path(raw_dir).resolve()
    driver = analysis_dir / "native" / "kaipanla_guest_challenge.py"
    if not driver.is_file():
        raise FileNotFoundError(f"Kaipanla guest protocol driver not found: {driver}")
    raw_dir.mkdir(parents=True, exist_ok=True)

    params = {
        "stock_id": stock_id,
        "duration": duration,
        "kline_period": kline_period,
        "kline_count": kline_count,
    }
    snapshots: list[dict[str, Any]] = []
    commands: set[int] = set()
    connection_generations: set[int] = set()
    update_count = 0
    capture_started_at = datetime.now(SHANGHAI)
    stamp = capture_started_at.strftime("%Y%m%d_%H%M%S_%f")
    raw_path = raw_dir / f"stock_detail_{stock_id}_{stamp}.jsonl"
    diagnostics_path = raw_dir / f"stock_detail_{stock_id}_{stamp}.log"
    with tempfile.TemporaryDirectory(prefix="kaipanla-stock-detail-") as temp_name:
        temp_dir = Path(temp_name)
        response_path = temp_dir / "stock_detail.jsonl"
        raw_frames_path = temp_dir / "stock_detail_frames.jsonl"
        log_path = temp_dir / "capture.log"
        command = [
            sys.executable, str(driver),
            "--output", str(response_path),
            "--raw-output", str(raw_frames_path),
            "--stock-detail", stock_id,
            "--kline-period", str(kline_period),
            "--kline-count", str(kline_count),
            "--timeout", str(timeout),
            "--duration", str(duration),
        ]
        with log_path.open("wb") as log_stream:
            process = subprocess.Popen(
                command,
                cwd=str(analysis_dir),
                stdout=log_stream,
                stderr=subprocess.STDOUT,
            )
            response_stream = None
            line_number = 0
            try:
                while True:
                    if stop_event is not None and stop_event.is_set():
                        raise InterruptedError("single-stock detail subscription was cancelled")
                    if response_path.is_file():
                        if response_stream is None:
                            response_stream = response_path.open("r", encoding="utf-8")
                        while True:
                            line = response_stream.readline()
                            if not line:
                                break
                            line_number += 1
                            if not line.strip():
                                continue
                            try:
                                snapshot = json.loads(line)
                            except ValueError as exc:
                                raise RuntimeError(f"Invalid stock-detail JSON at line {line_number}") from exc
                            if not isinstance(snapshot, dict) or not isinstance(snapshot.get("data"), dict):
                                raise RuntimeError(f"Malformed stock-detail response at line {line_number}")
                            if str(snapshot.get("stock_id", "")) != stock_id:
                                raise RuntimeError(f"Unexpected stock ID in command {snapshot.get('command')}")
                            connection_generations.add(int(snapshot.get("connection_generation", 1)))
                            commands.add(int(snapshot.get("command", 0)))
                            update_count += 1
                            if on_update is not None:
                                on_update(snapshot)
                            if collect_updates:
                                snapshots.append(snapshot)

                    return_code = process.poll()
                    if return_code is not None:
                        if response_stream is not None:
                            while True:
                                line = response_stream.readline()
                                if not line:
                                    break
                                line_number += 1
                                if not line.strip():
                                    continue
                                snapshot = json.loads(line)
                                if not isinstance(snapshot, dict) or not isinstance(snapshot.get("data"), dict):
                                    raise RuntimeError(f"Malformed stock-detail response at line {line_number}")
                                connection_generations.add(int(snapshot.get("connection_generation", 1)))
                                commands.add(int(snapshot.get("command", 0)))
                                update_count += 1
                                if on_update is not None:
                                    on_update(snapshot)
                                if collect_updates:
                                    snapshots.append(snapshot)
                        break
                    time.sleep(0.1)
            except BaseException:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                if raw_frames_path.is_file() and raw_frames_path.stat().st_size:
                    shutil.copy2(raw_frames_path, raw_path)
                raise
            finally:
                if response_stream is not None:
                    response_stream.close()

        if raw_frames_path.is_file() and raw_frames_path.stat().st_size:
            shutil.copy2(raw_frames_path, raw_path)
        if process.returncode:
            tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-30:]
            raise RuntimeError(
                f"Kaipanla stock-detail capture failed (exit {process.returncode}):\n" + "\n".join(tail)
            )
        if not commands:
            raise RuntimeError(f"Kaipanla returned no detail data for stock {stock_id}")
        captured_at = datetime.now(SHANGHAI)
        shutil.copy2(log_path, diagnostics_path)

    expected = {2005, 2010, 2011, 2015, 2001, 2002, 2400, 2402}
    metadata = {
        "source": "Kaipanla APK guest Socket single-stock detail",
        "captured_at": captured_at.isoformat(timespec="seconds"),
        "stock_id": stock_id,
        "commands_received": sorted(commands),
        "commands_missing": sorted(expected - commands),
        "update_count": update_count,
        "connection_generations": sorted(connection_generations),
        "reconnect_count": max(0, len(connection_generations) - 1),
        "request_params": params,
        "raw_file": str(raw_path) if raw_path.is_file() else "",
        "diagnostics_file": str(diagnostics_path),
        "duration_seconds": duration,
    }
    return snapshots, metadata


def fetch_limit_up_ladder(
    analysis_dir: Path | None,
    raw_dir: Path,
    *,
    command_id: int = 2120,
    pid_type: int,
    order_type: int = 4,
    sort_type: int = 0,
    duration: float = 5.0,
    timeout: float = 30.0,
    on_snapshot: Callable[[dict[str, Any]], None] | None = None,
    collect_snapshots: bool = True,
    stop_event: Any | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Capture APK command 2120 (limit-up) or 2121 (broken-board) ladder pushes."""
    if command_id not in (2120, 2121):
        raise ValueError("command_id must be 2120 (limit-up) or 2121 (broken-board)")
    if pid_type not in range(1, 6) or order_type < 0 or sort_type not in (0, 1):
        raise ValueError("pid_type must be 1-5, order_type non-negative, sort_type 0/1")
    if duration < 0 or timeout <= 0:
        raise ValueError("duration cannot be negative and timeout must be positive")
    analysis_dir = Path(analysis_dir).resolve() if analysis_dir else BUNDLED_ANALYSIS_DIR
    raw_dir = Path(raw_dir).resolve()
    driver = analysis_dir / "native" / "kaipanla_guest_challenge.py"
    if not driver.is_file():
        raise FileNotFoundError(f"Kaipanla guest protocol driver not found: {driver}")
    raw_dir.mkdir(parents=True, exist_ok=True)

    params = {"command_id": command_id, "pid_type": pid_type,
              "order_type": order_type, "sort_type": sort_type}
    snapshots: list[dict[str, Any]] = []
    snapshot_count = row_count = 0
    connection_generations: set[int] = set()
    last_snapshot: dict[str, Any] | None = None
    raw_path: Path | None = None
    with tempfile.TemporaryDirectory(prefix="kaipanla-limit-up-") as temp_name:
        temp_dir = Path(temp_name)
        response_path = temp_dir / "limit_up_ladder.jsonl"
        raw_frames_path = temp_dir / "limit_up_ladder.frames"
        log_path = temp_dir / "capture.log"
        command = [
            sys.executable, str(driver),
            "--output", str(response_path),
            "--raw-output", str(raw_frames_path),
            "--limit-up-ladder",
            "--ladder-command", str(command_id),
            "--pid-type", str(pid_type),
            "--order-type", str(order_type),
            "--ladder-sort-type", str(sort_type),
            "--timeout", str(timeout),
            "--duration", str(duration),
        ]
        with log_path.open("wb") as log_stream:
            process = subprocess.Popen(
                command, cwd=str(analysis_dir), stdout=log_stream, stderr=subprocess.STDOUT,
            )
            response_stream = None
            line_number = 0

            def consume(line: str) -> None:
                nonlocal line_number, snapshot_count, row_count, last_snapshot
                line_number += 1
                if not line.strip():
                    return
                try:
                    snapshot = json.loads(line)
                except ValueError as exc:
                    raise RuntimeError(f"Invalid command {command_id} JSON snapshot at line {line_number}") from exc
                if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
                    raise RuntimeError(f"Malformed command {command_id} snapshot at line {line_number}")
                if int(snapshot.get("command", 0)) != command_id:
                    raise RuntimeError(
                        f"command {command_id} capture returned command={snapshot.get('command')}"
                    )
                connection_generations.add(int(snapshot.get("connection_generation", 1)))
                if int(snapshot.get("pid_type", 0)) != pid_type:
                    raise RuntimeError(f"command {command_id} returned pidType={snapshot.get('pid_type')} for {pid_type}")
                if on_snapshot is not None:
                    on_snapshot(snapshot)
                if collect_snapshots:
                    snapshots.append(snapshot)
                last_snapshot = snapshot
                snapshot_count += 1
                row_count += len(snapshot["items"])

            try:
                while True:
                    if stop_event is not None and stop_event.is_set():
                        raise InterruptedError(f"command {command_id} ladder subscription was cancelled")
                    if response_path.is_file():
                        if response_stream is None:
                            response_stream = response_path.open("r", encoding="utf-8")
                        while True:
                            line = response_stream.readline()
                            if not line:
                                break
                            consume(line)
                    return_code = process.poll()
                    if return_code is not None:
                        if response_stream is not None:
                            while True:
                                line = response_stream.readline()
                                if not line:
                                    break
                                consume(line)
                        break
                    time.sleep(0.1)
            except BaseException:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                raise
            finally:
                if response_stream is not None:
                    response_stream.close()

            if process.returncode:
                tail = log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-30:]
                raise RuntimeError(
                    f"Kaipanla command {command_id} failed (exit {process.returncode}):\n" + "\n".join(tail)
                )
            if not snapshot_count:
                raise RuntimeError(f"Kaipanla command {command_id} returned no snapshots for pidType={pid_type}")
            captured_at = datetime.now(SHANGHAI)
            stamp = captured_at.strftime("%Y%m%d_%H%M%S_%f")
            raw_path = raw_dir / f"limit_up_ladder_{command_id}_{pid_type}_{stamp}.frames"
            if raw_frames_path.is_file():
                shutil.copy2(raw_frames_path, raw_path)
            diagnostics_path = raw_dir / f"limit_up_ladder_{command_id}_{pid_type}_{stamp}.log"
            shutil.copy2(log_path, diagnostics_path)

    metadata = {
        "source": f"APK guest Socket service SubQxZtSituation{'ZTStockList' if command_id == 2120 else 'PBStockList'}, command {command_id}",
        "captured_at": captured_at.isoformat(timespec="seconds"),
        "snapshot_count": snapshot_count,
        "row_count": row_count,
        "connection_generations": sorted(connection_generations),
        "reconnect_count": max(0, len(connection_generations) - 1),
        "pid_type": pid_type,
        "command_id": command_id,
        "request_params": params,
        "server_total": int(last_snapshot.get("total", 0)) if last_snapshot else 0,
        "data_day": str(last_snapshot.get("day", "")) if last_snapshot else "",
        "raw_file": str(raw_path) if raw_path and raw_path.is_file() else "",
        "diagnostics_file": str(diagnostics_path),
        "duration_seconds": duration,
    }
    return snapshots, metadata


def _load_dataset_parser(driver: Path):
    return _load_driver_module(driver).parse_plate_dataset


def _load_driver_module(driver: Path):
    spec = importlib.util.spec_from_file_location("_kaipanla_guest_challenge", driver)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load parser from {driver}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def fetch_kline_history(
    stock_id: str,
    *,
    period: int = 1,
    count: int = 120,
    offset: int = 0,
    page_size: int = 1000,
    timeout: float = 8.0,
    harness: Any = None,
    socket_factory: Any = None,
) -> dict[str, Any]:
    """Fetch historical K-line bars for a plate (e.g. ``801001``) or stock via command 2402.

    Supports counts > 1000 automatically via ``offset`` pagination on a single mTLS connection.
    """
    import socket as _socket
    import time as _time
    import uuid as _uuid
    from . import auth as _auth
    from . import socket_proto as _sp

    code = str(stock_id).strip()
    if not code:
        raise ValueError("stock_id must not be empty")
    if period < 1 or count < 1 or offset < 0 or not 1 <= page_size <= 1000 or timeout <= 0:
        raise ValueError("period >= 1, count >= 1, offset >= 0, 1 <= page_size <= 1000, timeout > 0 required")

    active_harness = harness if harness is not None else _auth.create_auth_harness(verbose=False)
    if socket_factory is None:
        ctx = _sp.load_mtls_context()[0]
        raw_sock = _socket.create_connection((_sp.SERVER_HOST, _sp.SERVER_PORT), timeout=timeout)
        sock = ctx.wrap_socket(raw_sock, server_hostname=_sp.TLS_SNI)
        sock.settimeout(timeout)
    else:
        sock = socket_factory()

    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[int, int]] = set()
    pages = 0
    last_meta: dict[str, Any] = {}
    try:
        stime = chal = None
        for _ in range(8):
            pkt = _sp.read_packet(sock)
            if pkt.get("command") == 260:
                fields = {f: v for f, _w, v in _sp.parse_proto(pkt["body"])}
                stime = int(fields[1])
                chal = bytes(fields[2]).decode("utf-8")
                break
        if stime is None or chal is None:
            raise RuntimeError("missing Kaipanla command 260 challenge")
        dev = str(_uuid.uuid4())
        sig = active_harness.sign(chal, dev, "99", str(stime))
        sock.sendall(_sp.make_packet(3, 2, 610, (2 << 3) | 1, body=active_harness.encode_aes_gcm(_sp.auth_request(dev, sig))))
        for _ in range(8):
            pkt = _sp.read_packet(sock)
            _sp.decrypt_packet_body(active_harness, pkt)
            if pkt.get("command") in (601, 610):
                break
        else:
            raise RuntimeError("Kaipanla guest auth did not succeed")

        cursor = offset
        while len(rows) < count:
            want = min(page_size, count - len(rows))
            req = _sp.encode_kline_history_request(code, kline_period=period, offset=cursor, count=want)
            sock.sendall(_sp.make_packet(3, 3, 2402, 1, body=active_harness.encode_aes_gcm(req)))
            deadline = _time.monotonic() + timeout
            page_data = None
            while _time.monotonic() < deadline:
                pkt = _sp.read_packet(sock)
                _sp.decrypt_packet_body(active_harness, pkt)
                if pkt.get("command") == 2402:
                    page_data = _sp.parse_stock_detail_response(2402, pkt["body"])
                    break
            if page_data is None:
                raise TimeoutError(f"timed out waiting for command 2402 page offset={cursor}")
            pages += 1
            last_meta = {k: page_data.get(k) for k in ("period", "timestamp", "total_market_cap_raw", "issue_price_raw", "plate_type", "plate_day")}
            items = page_data.get("items") or []
            if not items:
                break
            added = 0
            for item in items:
                day_int = int(item.get("day") or 0)
                time_int = int(item.get("time") or 0)
                if (day_int, time_int) in seen_keys:
                    continue
                seen_keys.add((day_int, time_int))
                day_str = str(day_int)
                iso_date = f"{day_str[:4]}-{day_str[4:6]}-{day_str[6:8]}" if len(day_str) == 8 else ""
                rows.append({
                    **item,
                    "date": iso_date,
                    "open": round((item.get("open_raw") or 0) / 10000.0, 4),
                    "close": round((item.get("close_raw") or 0) / 10000.0, 4),
                    "high": round((item.get("high_raw") or 0) / 10000.0, 4),
                    "low": round((item.get("low_raw") or 0) / 10000.0, 4),
                    "volume_lots": int(item.get("volume_raw") or 0),
                    "turnover_yuan": int(item.get("turnover_raw") or 0),
                    "turnover_rate_pct": float(item.get("turnover_rate_raw") or 0.0),
                })
                added += 1
            if len(items) < want or added == 0:
                break
            cursor += len(items)
    finally:
        try:
            sock.close()
        except Exception:
            pass

    return {
        "stock_id": code,
        "period": period,
        "count": len(rows),
        "pages": pages,
        "items": rows,
        "metadata": last_meta,
    }

