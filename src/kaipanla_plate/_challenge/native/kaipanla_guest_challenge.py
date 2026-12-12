"""Low-level Kaipanla guest challenge driver used by the kaipanla_plate package."""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import os
import random
import select
import socket
import ssl
import struct
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.serialization import pkcs12


HERE = Path(__file__).resolve().parent
APK_PASSWORD = b"kaipan_ios_2026"
PKCS12_PATH = HERE / "kaipanla_client.p12"
SO_PATH = HERE / "libauthSign.so"
ASSET_PATH = HERE.parent / "assets" / "middle_new.bin"
CA_PATH = HERE / "kaipan_root_ca.pem"
SERVER_HOST = "124.71.5.135"
SERVER_PORT = 17000
TLS_SNI = "socket.kaipan.com"
SHANGHAI = timezone(timedelta(hours=8))
HEARTBEAT_PACKET = b"\x10\x00\x00\x00\x00"
HEARTBEAT_INTERVAL_SECONDS = 7.0
HEARTBEAT_FIRST_DELAY_SECONDS = 6.0
RECONNECT_BACKOFF_SECONDS = (1.0, 2.0, 4.0, 8.0, 15.0, 30.0)


def load_signer():
    spec = importlib.util.spec_from_file_location("kaipanla_auth_sign", HERE / "android_jni_emulator.py")
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module.AuthSignHarness(SO_PATH, ASSET_PATH, verbose=False)


def varint(value: int) -> bytes:
    value &= (1 << 64) - 1
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def pb_int(field: int, value: int) -> bytes:
    return varint(field << 3) + varint(value)


def pb_string(field: int, value: str) -> bytes:
    data = value.encode("utf-8")
    return varint((field << 3) | 2) + varint(len(data)) + data


def parse_proto(data: bytes) -> list[tuple[int, int, Any]]:
    fields: list[tuple[int, int, Any]] = []
    i = 0

    def read_varint() -> int:
        nonlocal i
        value = shift = 0
        while i < len(data):
            byte = data[i]
            i += 1
            value |= (byte & 0x7F) << shift
            if byte < 0x80:
                return value
            shift += 7
            if shift > 70:
                break
        raise ValueError("invalid protobuf varint")

    while i < len(data):
        key = read_varint()
        field, wire = key >> 3, key & 7
        if wire == 0:
            value = read_varint()
        elif wire == 1:
            value = data[i:i + 8]
            i += 8
        elif wire == 2:
            size = read_varint()
            value = data[i:i + size]
            i += size
        elif wire == 5:
            value = data[i:i + 4]
            i += 4
        else:
            raise ValueError(f"unsupported protobuf wire type {wire}")
        if i > len(data):
            raise ValueError("truncated protobuf field")
        fields.append((field, wire, value))
    return fields


def make_packet(kind: int, sequence: int, command: int, flags: int,
                body: bytes = b"", extension: bytes = b"") -> bytes:
    tail = (struct.pack(">H", sequence) + struct.pack(">H", command) + bytes([flags])
            + struct.pack(">H", len(extension)) + extension + body)
    return bytes([kind << 4]) + struct.pack(">I", len(tail)) + tail


def read_exact(sock: ssl.SSLSocket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        part = sock.recv(size - len(chunks))
        if not part:
            raise EOFError("Kaipanla closed the socket")
        chunks.extend(part)
    return bytes(chunks)


def read_packet(sock: ssl.SSLSocket) -> dict[str, Any]:
    head = read_exact(sock, 5)
    kind, length = head[0] >> 4, struct.unpack(">I", head[1:])[0]
    if length > 16 * 1024 * 1024:
        raise ValueError(f"oversized server frame: {length}")
    tail = read_exact(sock, length)
    if kind == 1:
        return {
            "kind": kind, "length": length, "sequence": None,
            "command": None, "flags": None, "extension": b"", "body": tail,
            "heartbeat": True,
        }
    offset = 0
    sequence = None
    topic = ""
    if kind in (3, 4, 5):
        sequence = struct.unpack_from(">H", tail, offset)[0]
        offset += 2
    elif kind == 6:
        if len(tail) < 2:
            raise ValueError("truncated topic frame: missing topic length")
        topic_length = struct.unpack_from(">H", tail, offset)[0]
        offset += 2
        if offset + topic_length > len(tail):
            raise ValueError("truncated topic frame: topic exceeds frame length")
        topic = tail[offset:offset + topic_length].decode("utf-8", "replace")
        offset += topic_length
    if offset + 5 > len(tail):
        raise ValueError(f"truncated command frame header for kind={kind}")
    command = struct.unpack_from(">H", tail, offset)[0]
    offset += 2
    flags = tail[offset]
    offset += 1
    ext_len = struct.unpack_from(">H", tail, offset)[0]
    offset += 2
    extension = tail[offset:offset + ext_len]
    offset += ext_len
    return {"kind": kind, "length": length, "sequence": sequence,
            "topic": topic, "command": command, "flags": flags,
            "extension": extension, "body": tail[offset:]}


def read_live_packet(sock: ssl.SSLSocket, timeout: float,
                     heartbeat_state: dict[str, Any]) -> dict[str, Any] | None:
    """Wait for a business frame while sending the APK's kind=1 keepalive."""
    deadline = time.monotonic() + max(0.0, timeout)
    while True:
        now = time.monotonic()
        if now >= deadline:
            return None

        next_heartbeat = float(heartbeat_state.setdefault(
            "next_at", now + HEARTBEAT_FIRST_DELAY_SECONDS,
        ))
        wait_for = min(deadline - now, max(0.0, next_heartbeat - now))
        try:
            pending = sock.pending() > 0
        except (AttributeError, OSError):
            pending = False
        readable = [sock] if pending else select.select(
            [sock], [], [], wait_for,
        )[0]
        if readable:
            packet = read_packet(sock)
            if packet.get("heartbeat"):
                heartbeat_state["received"] = int(heartbeat_state.get("received", 0)) + 1
                continue
            return packet

        now = time.monotonic()
        if now >= next_heartbeat and now < deadline:
            sock.sendall(HEARTBEAT_PACKET)
            heartbeat_state["sent"] = int(heartbeat_state.get("sent", 0)) + 1
            heartbeat_state["next_at"] = now + HEARTBEAT_INTERVAL_SECONDS
            if heartbeat_state["sent"] == 1:
                print("socket heartbeat enabled; interval=7s", flush=True)
            continue
        if now >= deadline:
            return None


def decrypt_packet_body(harness: Any, packet: dict[str, Any]) -> None:
    if packet["flags"] & 1:
        plaintext = harness.decode_aes_gcm(packet["body"])
        if not plaintext:
            raise RuntimeError(f"native AES-GCM decoder returned empty body for cmd={packet['command']}")
        packet["body"] = plaintext


def parse_plate_dataset(data: bytes) -> tuple[int, int, list[dict[str, Any]]]:
    top_fields = parse_proto(data)
    top = {field: value for field, wire, value in top_fields if wire != 2}
    rows: list[dict[str, Any]] = []
    for field, wire, value in top_fields:
        if field not in (4, 6) or wire != 2:
            continue
        item = {f: v for f, item_wire, v in parse_proto(bytes(value))}
        code = bytes(item.get(1, b"")).decode("utf-8", "replace")
        name = bytes(item.get(2, b"")).decode("utf-8", "replace")
        parent = bytes(item.get(6, b"")).decode("utf-8", "replace")
        rows.append({"name": name, "code": code,
                     "parent_code": "" if parent in ("", "0") else parent,
                     "type": int(item.get(4, 0))})
    if not rows:
        raise RuntimeError("Kaipanla plate dataset contained no add/update items")
    return int(top.get(1, 0)), int(top.get(2, 0)), rows


def parse_stock_related_plate_response(data: bytes) -> dict[str, Any]:
    """Parse APK service command 2010 (SubStockRelatedPlateList)."""
    fields = parse_proto(data)
    stock_id = next(
        (bytes(value).decode("utf-8", "replace") for field, wire, value in fields
         if field == 1 and wire == 2),
        "",
    )
    indexes: list[int] = []
    for field, wire, value in fields:
        if field != 3:
            continue
        if wire == 0:
            indexes.append(int(value))
        elif wire == 2:
            indexes.extend(_packed_varints(bytes(value)))
    max_size = next((int(value) for field, wire, value in fields if field == 4 and wire == 0), 0)
    items = []
    for field, wire, value in fields:
        if field != 2 or wire != 2:
            continue
        item_fields = parse_proto(bytes(value))
        item = {item_field: (item_wire, item_value)
                for item_field, item_wire, item_value in item_fields}

        def string_value(number: int) -> str:
            entry = item.get(number)
            return bytes(entry[1]).decode("utf-8", "replace") if entry and entry[0] == 2 else ""

        def float_value(number: int) -> float:
            entry = item.get(number)
            if not entry or entry[0] != 5 or len(entry[1]) != 4:
                return 0.0
            return struct.unpack("<f", bytes(entry[1]))[0]

        def int_value(number: int) -> int:
            entry = item.get(number)
            return int(entry[1]) if entry and entry[0] == 0 else 0

        items.append({
            "plate_id": string_value(1),
            "plate_name": string_value(2),
            "plate_inc_rate": float_value(3),
            "stock_id": string_value(4),
            "stock_name": string_value(5),
            "stock_inc_rate": float_value(6),
            "relation_type_code": int_value(7),
        })
    return {
        "stock_id": stock_id,
        "items": items,
        "indexes": indexes,
        "max_size": max_size,
    }


def _proto_index(data: bytes) -> dict[int, list[tuple[int, Any]]]:
    indexed: dict[int, list[tuple[int, Any]]] = {}
    for field, wire, value in parse_proto(data):
        indexed.setdefault(field, []).append((wire, value))
    return indexed


def _proto_value(indexed: dict[int, list[tuple[int, Any]]], field: int,
                 default: Any = 0) -> Any:
    values = indexed.get(field)
    return values[-1][1] if values else default


def _proto_string(indexed: dict[int, list[tuple[int, Any]]], field: int) -> str:
    value = _proto_value(indexed, field, b"")
    return bytes(value).decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


def _proto_float(indexed: dict[int, list[tuple[int, Any]]], field: int) -> float:
    wire, value = (indexed.get(field) or [(0, 0)])[-1]
    if wire == 5 and len(value) == 4:
        return struct.unpack("<f", bytes(value))[0]
    if wire == 1 and len(value) == 8:
        return struct.unpack("<d", bytes(value))[0]
    return float(value) if wire == 0 else 0.0


def _parse_stock_pk(data: bytes) -> dict[str, Any]:
    fields = _proto_index(data)
    result = {
        "stock_id": _proto_string(fields, 1),
        "stock_name": _proto_string(fields, 2),
        "stock_tag": _proto_string(fields, 3),
        "day": _proto_value(fields, 10),
        "time": _proto_value(fields, 11),
        "status": _proto_value(fields, 12),
        "pre_close_raw": _proto_value(fields, 13),
        "latest_raw": _proto_value(fields, 14),
        "open_raw": _proto_value(fields, 15),
        "high_raw": _proto_value(fields, 16),
        "low_raw": _proto_value(fields, 17),
        "high_limit_raw": _proto_value(fields, 18),
        "low_limit_raw": _proto_value(fields, 19),
        "volume_raw": _proto_value(fields, 20),
        "turnover_raw": _proto_value(fields, 21),
        "amplitude_raw": _proto_float(fields, 22),
        "turnover_rate_raw": _proto_float(fields, 23),
        "volume_ratio_raw": _proto_float(fields, 24),
        "market_cap_raw": _proto_value(fields, 25),
        "float_market_cap_raw": _proto_value(fields, 26),
        "real_float_market_cap_raw": _proto_value(fields, 27),
        "financing_tag": _proto_value(fields, 28),
        "average_price_raw": _proto_value(fields, 29),
        "entrust_ratio_raw": _proto_float(fields, 30),
        "pe_ratio_raw": _proto_float(fields, 32),
        "pb_ratio_raw": _proto_float(fields, 33),
        "total_shares_raw": _proto_value(fields, 34),
        "float_shares_raw": _proto_value(fields, 35),
        "pledge_ratio_raw": _proto_float(fields, 36),
        "in_volume_raw": _proto_value(fields, 37),
        "out_volume_raw": _proto_value(fields, 38),
        "closing_volume_raw": _proto_value(fields, 39),
        "closing_turnover_raw": _proto_value(fields, 40),
        "ttm_pe_ratio_raw": _proto_float(fields, 41),
        "yesterday_price_raw": _proto_value(fields, 42),
    }
    wt_wire, wt_payload = (fields.get(50) or [(0, b"")])[-1]
    bids: list[dict[str, Any]] = []
    asks: list[dict[str, Any]] = []
    totals: dict[str, Any] = {}
    if wt_wire == 2:
        wt = _proto_index(bytes(wt_payload))
        totals = {
            "buy_total_raw": _proto_value(wt, 7),
            "buy_turnover_raw": _proto_value(wt, 3),
            "sell_total_raw": _proto_value(wt, 5),
            "sell_turnover_raw": _proto_value(wt, 2),
            "limit_up_bid_turnover_raw": _proto_value(wt, 1),
        }
        for tag, target in ((8, bids), (6, asks)):
            for item_wire, item_data in wt.get(tag, []):
                if item_wire != 2:
                    continue
                item = _proto_index(bytes(item_data))
                target.append({
                    "price_raw": _proto_value(item, 1),
                    "price_color": _proto_value(item, 2),
                    "volume_raw": _proto_value(item, 3),
                    "turnover_raw": _proto_value(item, 4),
                })
    result["book"] = {**totals, "bids": bids, "asks": asks}
    return result


def _parse_stock_range_trade(data: bytes) -> dict[str, Any]:
    fields = _proto_index(data)
    items = []
    for wire, payload in fields.get(4, []):
        if wire != 2:
            continue
        item = _proto_index(bytes(payload))
        main_buy = _proto_float(item, 8)
        main_sell = _proto_float(item, 9)
        items.append({
            "time": _proto_string(item, 10),
            "large_capital_raw": _proto_float(item, 1),
            "medium_capital_raw": _proto_float(item, 2),
            "small_capital_raw": _proto_float(item, 3),
            "smallest_capital_raw": _proto_float(item, 4),
            "volume_rate_raw": _proto_float(item, 5),
            "yesterday_count_raw": _proto_value(item, 6),
            "turnover_raw": _proto_float(item, 7),
            "main_buy_raw": main_buy,
            "main_sell_raw": main_sell,
            "main_net_raw": main_buy + main_sell,
        })
    return {
        "stock_id": _proto_string(fields, 1),
        "day": _proto_string(fields, 2),
        "total": _proto_value(fields, 3),
        "items": items,
    }


def _parse_stock_min_wt(data: bytes) -> dict[str, Any]:
    fields = _proto_index(data)
    items = []
    for wire, payload in fields.get(10, []):
        if wire != 2:
            continue
        item = _proto_index(bytes(payload))
        def levels(tag: int) -> list[dict[str, int]]:
            result = []
            for level_wire, level_payload in item.get(tag, []):
                if level_wire != 2:
                    continue
                level = _proto_index(bytes(level_payload))
                result.append({"price_raw": _proto_value(level, 1),
                               "volume_raw": _proto_value(level, 3)})
            return result
        items.append({
            "time": _proto_value(item, 1),
            "sell_turnover_raw": _proto_value(item, 2),
            "buy_turnover_raw": _proto_value(item, 3),
            "sell_total_raw": _proto_value(item, 4),
            "buy_total_raw": _proto_value(item, 5),
            "asks": levels(6),
            "bids": levels(7),
        })
    return {
        "stock_id": _proto_string(fields, 1),
        "total": _proto_value(fields, 2),
        "pre_close_raw": _proto_value(fields, 3),
        "items": items,
    }


def _parse_trans_price(data: bytes) -> dict[str, Any]:
    fields = _proto_index(data)
    return {
        "stock_id": _proto_string(fields, 1),
        "day": _proto_value(fields, 2),
        "pre_close_raw": _proto_value(fields, 3),
        "high_raw": _proto_value(fields, 4),
        "low_raw": _proto_value(fields, 5),
        "status": _proto_value(fields, 6),
        "timestamp": _proto_value(fields, 7),
        "data_timestamp": _proto_value(fields, 8),
        "total": _proto_value(fields, 9),
        "items": [
            {
                "time": _proto_value((item := _proto_index(bytes(payload))), 1),
                "latest_raw": _proto_value(item, 2),
                "average_raw": _proto_value(item, 3),
                "origin_raw": _proto_value(item, 4),
            }
            for wire, payload in fields.get(10, []) if wire == 2
        ],
    }


def _parse_trans_vol_tur(data: bytes) -> dict[str, Any]:
    fields = _proto_index(data)
    return {
        "stock_id": _proto_string(fields, 1),
        "day": _proto_value(fields, 2),
        "total": _proto_value(fields, 9),
        "items": [
            {
                "time": _proto_value((item := _proto_index(bytes(payload))), 1),
                "volume_raw": _proto_value(item, 2),
                "turnover_raw": _proto_value(item, 3),
                "color_code": _proto_value(item, 4),
                "origin_raw": _proto_value(item, 5),
            }
            for wire, payload in fields.get(10, []) if wire == 2
        ],
    }


def _parse_kline(data: bytes) -> dict[str, Any]:
    fields = _proto_index(data)
    items = []
    for wire, payload in fields.get(20, []):
        if wire != 2:
            continue
        item = _proto_index(bytes(payload))
        extra_10_raw = _proto_value(item, 10)
        main_net_yuan = (
            extra_10_raw - (1 << 64)
            if isinstance(extra_10_raw, int) and extra_10_raw >= (1 << 63)
            else extra_10_raw
        )
        items.append({
            "day": _proto_value(item, 1),
            "time": _proto_value(item, 2),
            "open_raw": _proto_value(item, 3),
            "close_raw": _proto_value(item, 4),
            "high_raw": _proto_value(item, 5),
            "low_raw": _proto_value(item, 6),
            "volume_raw": _proto_value(item, 7),
            "turnover_raw": _proto_value(item, 8),
            "turnover_rate_raw": _proto_float(item, 9),
            "extra_10_raw": extra_10_raw,
            "main_net_yuan": main_net_yuan,
            "limit_up_reason": _proto_string(item, 30),
            "limit_up_state": _proto_value(item, 33),
        })
    return {
        "stock_id": _proto_string(fields, 1),
        "period": _proto_value(fields, 2),
        "timestamp": _proto_value(fields, 3),
        "total_market_cap_raw": _proto_value(fields, 8),
        "issue_price_raw": _proto_value(fields, 9),
        "plate_type": _proto_value(fields, 10),
        "plate_day": _proto_string(fields, 11),
        "items": items,
    }


def parse_stock_detail_response(command: int, data: bytes) -> dict[str, Any]:
    """Parse the APK single-stock detail commands into stable named fields."""
    if command == 2005:
        return _parse_stock_pk(data)
    if command == 2010:
        return parse_stock_related_plate_response(data)
    if command == 2011:
        return _parse_stock_range_trade(data)
    if command == 2015:
        return _parse_stock_min_wt(data)
    if command == 2001:
        return _parse_trans_price(data)
    if command == 2002:
        return _parse_trans_vol_tur(data)
    if command in (2400, 2402):
        return _parse_kline(data)
    raise ValueError(f"unsupported single-stock detail command: {command}")


def encode_kline_history_request(
    stock_id: str,
    *,
    kline_period: int = 1,
    offset: int = 0,
    count: int = 120,
) -> bytes:
    """Encode a one-shot APK command 2402 historical K-line request (stock or plate ID)."""
    code = str(stock_id).strip()
    if not code or any(char not in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._-" for char in code):
        raise ValueError("stock_id must contain only letters, digits, dot, underscore or hyphen")
    if kline_period < 1 or offset < 0 or count < 1 or count > 1000:
        raise ValueError("kline_period must be >= 1, offset >= 0, and 1 <= count <= 1000")
    return pb_string(1, code) + pb_int(2, kline_period) + pb_int(4, offset) + pb_int(5, count)


def encode_stock_detail_requests(stock_id: str, *, kline_period: int = 1,
                                 kline_count: int = 120) -> list[tuple[int, int, bytes]]:
    """Build the APK single-stock subscription and historical K-line requests."""
    stock_id = str(stock_id).strip()
    if not stock_id or any(char not in "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz._-" for char in stock_id):
        raise ValueError("stock_id must contain only letters, digits, dot, underscore or hyphen")
    if kline_period < 1 or kline_count < 1:
        raise ValueError("kline_period and kline_count must be positive")
    hq_req = pb_string(1, stock_id)
    hq_list_req = hq_req + pb_int(2, 0)
    return [
        (2005, 4, hq_req),
        (2010, 4, hq_req),
        (2011, 4, hq_list_req),
        (2015, 4, hq_list_req),
        (2001, 4, hq_list_req),
        (2002, 4, hq_list_req),
        # APK's KlineReq builder sets only stockId and period; sType (field 3)
        # stays at its protobuf default of zero for the live command 2400.
        (2400, 4, hq_req + pb_int(2, kline_period)),
        (2402, 3, hq_req + pb_int(2, kline_period) + pb_int(4, 0) + pb_int(5, kline_count)),
    ]


def encode_realtime_lhb_request(
    *, quota_type: int = 0, sort_type: int = 1, limit_type: int = 0,
    start: int = 0, count: int = 30, cx_type: int = 0, st_type: int = 0,
    zb_type: int = 0, cyb_type: int = 0, kcb_type: int = 0,
    bjs_type: int = 1, index_type: str = "", start_time: int = 0,
    end_time: int = 0,
) -> bytes:
    """Encode the APK's RealtimeLHBReq for the stock list and its interval mode."""
    values = (
        (1, quota_type), (2, sort_type), (3, cx_type), (4, limit_type),
        (5, st_type), (6, zb_type), (7, cyb_type), (8, kcb_type), (9, bjs_type),
        (20, start), (21, count), (30, start_time), (31, end_time),
    )
    fields = [pb_int(field, value) for field, value in values if value != 0]
    if index_type:
        fields.append(pb_string(10, index_type))
    return b"".join(fields)


def _packed_varints(data: bytes) -> list[int]:
    values: list[int] = []
    offset = 0
    while offset < len(data):
        value = shift = 0
        while offset < len(data):
            byte = data[offset]
            offset += 1
            value |= (byte & 0x7F) << shift
            if byte < 0x80:
                values.append(value)
                break
            shift += 7
            if shift > 70:
                raise ValueError("invalid packed protobuf varint")
        else:
            raise ValueError("truncated packed protobuf varint")
    return values


def parse_realtime_lhb_response(data: bytes) -> dict[str, Any]:
    """Parse the APK's command 3004 response while preserving quote arrays."""
    fields = parse_proto(data)
    result: dict[str, Any] = {
        "quota_type": 0, "sort_type": 0, "cx_type": 0, "limit_type": 0,
        "st_type": 0, "zb_type": 0, "cyb_type": 0, "kcb_type": 0,
        "bjs_type": 0, "index_type": "", "start": 0, "count": 0,
        "total": 0, "min_mtime": 0, "max_mtime": 0, "days": [],
        "timestamp": 0, "indexes": [], "index_names": [], "items": [],
        "msg_id": 0,
    }
    scalar_fields = {
        1: "quota_type", 2: "sort_type", 3: "cx_type", 4: "limit_type",
        5: "st_type", 6: "zb_type", 7: "cyb_type", 8: "kcb_type",
        9: "bjs_type", 20: "start", 21: "count", 30: "total",
        31: "min_mtime", 32: "max_mtime", 34: "timestamp", 500: "msg_id",
    }
    for field, wire, value in fields:
        if field in scalar_fields and wire == 0:
            result[scalar_fields[field]] = int(value)
        elif field == 10 and wire == 2:
            result["index_type"] = bytes(value).decode("utf-8", "replace")
        elif field == 33 and wire == 2:
            result["days"].append(bytes(value).decode("utf-8", "replace"))
        elif field == 40:
            if wire == 0:
                result["indexes"].append(int(value))
            elif wire == 2:
                result["indexes"].extend(_packed_varints(bytes(value)))
        elif field == 50 and wire == 2:
            result["index_names"].append(bytes(value).decode("utf-8", "replace"))
        elif field == 41 and wire == 2:
            result["items"].append(_parse_realtime_quote_item(bytes(value)))
    return result


def encode_limit_up_ladder_request(
    pid_type: int, order_type: int = 4, sort_type: int = 0,
) -> bytes:
    """Encode the shared APK QxZtSituationStockReq used by commands 2120 and 2121."""
    if pid_type not in range(1, 6):
        raise ValueError("pid_type must be one of 1, 2, 3, 4, or 5")
    if order_type < 0 or sort_type not in (0, 1):
        raise ValueError("order_type must be non-negative and sort_type must be 0 or 1")
    return pb_int(1, pid_type) + pb_int(2, order_type) + pb_int(3, sort_type)


def parse_limit_up_ladder_response(data: bytes) -> dict[str, Any]:
    """Parse APK QxZtSituationStockResp, preserving the ladder's raw quote fields."""
    result: dict[str, Any] = {
        "pid_type": 0, "order_type": 0, "sort_type": 0, "day": "",
        "total": 0, "indexes": [], "items": [],
    }
    scalar_fields = {1: "pid_type", 2: "order_type", 3: "sort_type", 5: "total"}
    for field, wire, value in parse_proto(data):
        if field in scalar_fields and wire == 0:
            result[scalar_fields[field]] = int(value)
        elif field == 4 and wire == 2:
            result["day"] = bytes(value).decode("utf-8", "replace")
        elif field == 10 and wire == 2:
            result["items"].append(_parse_limit_up_ladder_item(bytes(value)))
        elif field == 11:
            if wire == 0:
                result["indexes"].append(int(value))
            elif wire == 2:
                result["indexes"].extend(_packed_varints(bytes(value)))
    return result


def encode_da_ban_stock_list_request(
    *, pid_type: int = 8, order_type: int = 18, sort_type: int = 1,
    index: int = 0, count: int = 30, cx_type: int = 0, st_type: int = 0,
    zb_type: int = 0, cyb_type: int = 0, kcb_type: int = 0,
) -> bytes:
    """Encode APK HQDaBan.SubDaBanStockList (Socket command 2103)."""
    if pid_type != 8:
        raise ValueError("auction list pid_type must be 8")
    if order_type < 0 or sort_type not in (0, 1):
        raise ValueError("order_type must be non-negative and sort_type must be 0 or 1")
    if index < 0 or count < 1:
        raise ValueError("index must be non-negative and count must be positive")
    filters = (cx_type, st_type, zb_type, cyb_type, kcb_type)
    if any(value not in (0, 1) for value in filters):
        raise ValueError("auction stock filters must be 0 or 1")

    values = (
        (1, pid_type), (2, order_type), (3, sort_type), (4, index),
        (5, count), (6, cx_type), (7, st_type), (8, zb_type),
        (9, cyb_type), (10, kcb_type),
    )
    return b"".join(pb_int(field, value) for field, value in values if value != 0)


def parse_da_ban_stock_list_response(data: bytes) -> dict[str, Any]:
    """Parse APK DaBanStockListResp, including indexed row updates."""
    result: dict[str, Any] = {
        "pid_type": 0, "order_type": 0, "sort_type": 0, "index": 0,
        "count": 0, "cx_type": 0, "st_type": 0, "zb_type": 0,
        "cyb_type": 0, "kcb_type": 0, "max_size": 0, "date": "",
        "indexes": [], "items": [],
    }
    scalar_fields = {
        1: "pid_type", 2: "order_type", 3: "sort_type", 4: "index",
        5: "count", 6: "cx_type", 7: "st_type", 8: "zb_type",
        9: "cyb_type", 10: "kcb_type", 22: "max_size",
    }
    for field, wire, value in parse_proto(data):
        if field in scalar_fields and wire == 0:
            result[scalar_fields[field]] = int(value)
        elif field == 20 and wire == 2:
            result["items"].append(_parse_da_ban_stock_list_item(bytes(value)))
        elif field == 21:
            if wire == 0:
                result["indexes"].append(int(value))
            elif wire == 2:
                result["indexes"].extend(_packed_varints(bytes(value)))
        elif field == 23 and wire == 2:
            result["date"] = bytes(value).decode("utf-8", "replace")
    return result


def _parse_da_ban_stock_list_item(data: bytes) -> dict[str, Any]:
    item: dict[str, Any] = {
        "stock_id": "", "stock_name": "", "stock_tag": "",
        "financing_tag": 0, "back_zt": 0, "warn_tag": "", "quotas_raw": [],
    }
    string_fields = {1: "stock_id", 2: "stock_name", 3: "stock_tag", 6: "warn_tag"}
    integer_fields = {4: "financing_tag", 5: "back_zt"}
    for field, wire, value in parse_proto(data):
        if field in string_fields and wire == 2:
            item[string_fields[field]] = bytes(value).decode("utf-8", "replace")
        elif field in integer_fields and wire == 0:
            item[integer_fields[field]] = int(value)
        elif field == 100 and wire == 2:
            item["quotas_raw"].append(bytes(value).decode("utf-8", "replace"))

    # APK ew0.U maps quota index 0 to dynamic array position/serverType 18.
    quota_names = {
        0: "limit_bid_amount_raw",
        1: "auction_change_raw",
        2: "auction_net_amount_raw",
        3: "auction_turnover_rate_raw",
        4: "auction_turnover_raw",
    }
    for index, name in quota_names.items():
        item[name] = item["quotas_raw"][index] if index < len(item["quotas_raw"]) else ""
    item["raw_protobuf_hex"] = data.hex()
    return item


def _parse_limit_up_ladder_item(data: bytes) -> dict[str, Any]:
    fields = parse_proto(data)
    text_fields = {1: "stock_id", 2: "stock_name", 8: "zt_reason",
                   10: "zt_reason_jump_id", 11: "zt_state", 18: "plate"}
    uint64_fields = {12: "zt_turnover", 13: "zt_max_turnover", 17: "total_turnover",
                     20: "real_circulation"}
    int64_fields = {14: "main_net_amount", 15: "main_buy", 16: "main_sell"}
    uint32_fields = {3: "tag", 4: "state", 5: "price_raw", 7: "zt_time",
                     9: "zt_reason_count"}
    float_fields = {6: "increase", 19: "amplitude", 21: "turnover_rate"}
    item: dict[str, Any] = {}
    for field, wire, value in fields:
        if field in text_fields and wire == 2:
            item[text_fields[field]] = bytes(value).decode("utf-8", "replace")
        elif field in uint64_fields and wire == 0:
            item[uint64_fields[field]] = int(value)
        elif field in int64_fields and wire == 0:
            number = int(value)
            item[int64_fields[field]] = number - (1 << 64) if number >= (1 << 63) else number
        elif field in uint32_fields and wire == 0:
            item[uint32_fields[field]] = int(value)
        elif field in float_fields and wire == 5 and len(value) == 4:
            item[float_fields[field]] = struct.unpack("<f", bytes(value))[0]
    if "price_raw" in item:
        item["price"] = item["price_raw"] / 10000.0
    item["raw_protobuf_hex"] = data.hex()
    return item


def _parse_realtime_quote_item(data: bytes) -> dict[str, Any]:
    item: dict[str, Any] = {
        "stock_id": "", "stock_name": "", "status": 0, "stock_tag": "",
        "financing_tag": 0, "lt_tag": "", "jc_tag": "", "kcb_tag": "",
        "xh_tag": "", "ts_tag": "", "kzz_tag": 0, "warn_tag": "",
        "news_flash_tag": "", "index_contribution": 0.0, "quotas": [],
        "kzz_quotas": [], "featured_quotas": [], "bid_quotas_raw_hex": "",
        "bid_quotas": {},
    }
    string_fields = {
        1: "stock_id", 2: "stock_name", 4: "stock_tag", 6: "lt_tag",
        7: "jc_tag", 8: "kcb_tag", 9: "xh_tag", 10: "ts_tag",
        12: "warn_tag", 13: "news_flash_tag",
    }
    int_fields = {3: "status", 5: "financing_tag", 11: "kzz_tag"}
    for field, wire, value in parse_proto(data):
        if field in string_fields and wire == 2:
            item[string_fields[field]] = bytes(value).decode("utf-8", "replace")
        elif field in int_fields and wire == 0:
            item[int_fields[field]] = int(value)
        elif field == 14 and wire == 5 and len(value) == 4:
            item["index_contribution"] = struct.unpack("<f", bytes(value))[0]
        elif field in (100, 101, 150) and wire == 2:
            key = {100: "quotas", 101: "kzz_quotas", 150: "featured_quotas"}[field]
            item[key].append(bytes(value).decode("utf-8", "replace"))
        elif field == 200 and wire == 2:
            raw_bid = bytes(value)
            item["bid_quotas_raw_hex"] = raw_bid.hex()
            item["bid_quotas"] = _parse_bid_quotas(raw_bid)
    if not item["stock_id"]:
        raise ValueError("command 3004 response item is missing stock_id")
    return item


def _parse_bid_quotas(data: bytes) -> dict[str, Any]:
    """Parse GroupStockQuotasResp.BidQuotos fields used by the APK."""
    bid: dict[str, Any] = {
        "price_line_raw_hex": "", "inc_rate": None, "price": None,
        "vol_ratio": None, "turnover": None,
    }
    for field, wire, value in parse_proto(data):
        if field == 1 and wire == 2:
            bid["price_line_raw_hex"] = bytes(value).hex()
        elif field == 2 and wire == 5 and len(value) == 4:
            bid["inc_rate"] = struct.unpack("<f", bytes(value))[0]
        elif field == 3 and wire == 0:
            bid["price"] = int(value)
        elif field == 4 and wire == 5 and len(value) == 4:
            bid["vol_ratio"] = struct.unpack("<f", bytes(value))[0]
        elif field == 5 and wire == 0:
            bid["turnover"] = int(value)
    return bid


def save_hierarchy(rows: list[dict[str, Any]], hierarchy_path: Path,
                   children_path: Path) -> tuple[int, int]:
    names = {row["code"]: row["name"] for row in rows}
    columns = ["板块名称", "代码", "父板块代码", "父板块名称"]
    missing_parents = sum(bool(row["parent_code"] and row["parent_code"] not in names)
                          for row in rows)

    def write(path: Path, values: list[dict[str, Any]]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            for row in values:
                parent = row["parent_code"]
                writer.writerow({"板块名称": row["name"], "代码": row["code"],
                                 "父板块代码": parent,
                                 "父板块名称": names.get(parent, "") if parent else ""})

    write(hierarchy_path, rows)
    children = [row for row in rows if row["parent_code"]]
    write(children_path, children)
    return len(children), missing_parents


def load_mtls_context() -> tuple[ssl.SSLContext, list[str]]:
    p12_data = PKCS12_PATH.read_bytes()
    key, cert, chain = pkcs12.load_key_and_certificates(p12_data, APK_PASSWORD)
    if key is None or cert is None:
        raise RuntimeError("APK client certificate bundle did not contain a key and certificate")
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    chain_pem = b"".join(c.public_bytes(serialization.Encoding.PEM) for c in (chain or []))
    key_pem = key.private_bytes(serialization.Encoding.PEM,
                                serialization.PrivateFormat.PKCS8,
                                serialization.NoEncryption())
    key_file = tempfile.NamedTemporaryFile(prefix="kpl-key-", suffix=".pem", delete=False)
    cert_file = tempfile.NamedTemporaryFile(prefix="kpl-cert-", suffix=".pem", delete=False)
    key_file.write(key_pem)
    key_file.close()
    cert_file.write(cert_pem + chain_pem)
    cert_file.close()
    try:
        context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=str(CA_PATH))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.maximum_version = ssl.TLSVersion.TLSv1_2
        context.set_ciphers("ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384")
        context.load_cert_chain(certfile=cert_file.name, keyfile=key_file.name)
    finally:
        for path in (key_file.name, cert_file.name):
            try:
                os.unlink(path)
            except OSError:
                pass
    return context, [cert.subject.rfc4514_string()]


def auth_request(device_id: str, signature: bytes) -> bytes:
    sig_hex = signature.hex()
    fields = [
        pb_string(1, device_id),
        pb_int(2, 1),
        pb_string(3, "6.4.20.1"),
        pb_int(4, 4),
        pb_string(5, sig_hex),
        pb_string(6, "0"),
        pb_string(7, "0"),
        pb_int(8, 99),
        pb_string(10, "w49"),
    ]
    return b"".join(fields)


def connect_authenticated_socket(args: Any, context: ssl.SSLContext,
                                 harness: Any) -> ssl.SSLSocket:
    """Open a fresh APK-compatible TLS connection and repeat guest auth."""
    raw = socket.create_connection((args.host, args.port), timeout=args.timeout)
    raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    raw.settimeout(args.timeout)
    sock: ssl.SSLSocket | None = None
    try:
        sock = context.wrap_socket(raw, server_hostname=TLS_SNI)
        print(f"TLS reconnected: {args.host}:{args.port}; {sock.version()}; {sock.cipher()[0]}", flush=True)
        challenge_packet = None
        for _ in range(8):
            packet = read_packet(sock)
            if packet.get("command") == 260:
                challenge_packet = packet
                break
        if challenge_packet is None:
            raise RuntimeError("server did not send command 260 challenge after reconnect")

        challenge_fields = {
            field: value for field, wire, value in parse_proto(challenge_packet["body"])
        }
        server_time = int(challenge_fields.get(1, 0))
        challenge = bytes(challenge_fields.get(2, b"")).decode("utf-8")
        if not challenge or not server_time:
            raise RuntimeError(
                f"malformed reconnect auth challenge: time={server_time}, "
                f"challenge_len={len(challenge)}"
            )
        signature = harness.sign(challenge, args.device_id, "99", str(server_time))
        if not signature or not any(signature):
            raise RuntimeError("native signer returned an empty reconnect signature")
        auth_plain = auth_request(args.device_id, signature)
        auth = harness.encode_aes_gcm(auth_plain)
        if not auth or harness.decode_aes_gcm(auth) != auth_plain:
            raise RuntimeError("reconnect AuthReq AES-GCM round trip mismatch")
        sock.sendall(make_packet(3, 2, 610, (2 << 3) | 1, body=auth))

        for _ in range(8):
            packet = read_packet(sock)
            decrypt_packet_body(harness, packet)
            if packet.get("command") == 201:
                fields = parse_proto(packet["body"])
                code = next((int(v) for f, w, v in fields if f == 1 and w == 0), None)
                message = next((bytes(v).decode("utf-8", "replace")
                                for f, w, v in fields if f == 2 and w == 2), "")
                raise RuntimeError(
                    f"Kaipanla rejected reconnect auth: code={code}, message={message!r}"
                )
            if packet.get("command") in (601, 610):
                print("guest auth restored; active subscription will be sent again", flush=True)
                return sock
            if packet.get("command") == 260:
                break
        raise RuntimeError("did not receive successful guest auth after reconnect")
    except BaseException:
        if sock is not None:
            sock.close()
        else:
            raw.close()
        raise


def run_live_capture_with_reconnect(initial_sock: ssl.SSLSocket, harness: Any,
                                    context: ssl.SSLContext, args: Any,
                                    capture: Any) -> int:
    """Keep a requested live window across socket drops and resubscribe per APK."""
    requested_duration = float(args.duration)
    args._resume_capture = False
    args._connection_generation = 1
    args._heartbeat_state = {
        "next_at": time.monotonic() + HEARTBEAT_FIRST_DELAY_SECONDS,
        "sent": 0,
        "received": 0,
    }
    if requested_duration == 0:
        return capture(initial_sock, harness, args)

    # The subscription helpers pause one second before sending their first
    # command. Keep that APK-matching setup outside the requested listen window.
    deadline = time.monotonic() + requested_duration + 2.0
    original_sock = initial_sock
    current_sock: ssl.SSLSocket | None = initial_sock
    owns_current_sock = False
    generation = 1
    consecutive_failures = 0
    connected_at = time.monotonic()
    last_error: BaseException | None = None

    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if last_error is not None:
                    raise RuntimeError(
                        f"live capture window expired after {consecutive_failures} "
                        "socket recovery attempt(s)"
                    ) from last_error
                raise RuntimeError("live capture window expired before a socket was available")

            if current_sock is None:
                delay_base = RECONNECT_BACKOFF_SECONDS[
                    min(max(consecutive_failures - 1, 0), len(RECONNECT_BACKOFF_SECONDS) - 1)
                ]
                delay = delay_base * random.uniform(0.8, 1.2)
                if delay >= remaining:
                    raise RuntimeError(
                        f"not enough capture time remains for reconnect backoff ({delay:.1f}s)"
                    ) from last_error
                print(
                    f"reconnect attempt {consecutive_failures}; "
                    f"retrying in {delay:.1f}s",
                    flush=True,
                )
                time.sleep(delay)
                try:
                    current_sock = connect_authenticated_socket(args, context, harness)
                except (EOFError, OSError) as exc:
                    last_error = exc
                    consecutive_failures += 1
                    print(f"reconnect failed: {exc}", flush=True)
                    continue
                owns_current_sock = True
                generation += 1
                connected_at = time.monotonic()
                print(f"subscription connection generation={generation}", flush=True)

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    "live capture window expired before the resumed subscription "
                    "could be sent"
                ) from last_error
            args.duration = remaining
            args._capture_deadline = deadline
            args._resume_capture = generation > 1
            args._connection_generation = generation
            args._heartbeat_state = {
                "next_at": time.monotonic() + HEARTBEAT_FIRST_DELAY_SECONDS,
                "sent": 0,
                "received": 0,
            }
            try:
                return capture(current_sock, harness, args)
            except (EOFError, OSError) as exc:
                last_error = exc
                heartbeat_state = args._heartbeat_state
                if time.monotonic() - connected_at >= 60.0:
                    consecutive_failures = 0
                consecutive_failures += 1
                print(
                    f"socket ended in generation={generation}: {exc}; "
                    f"heartbeats sent={heartbeat_state.get('sent', 0)}, "
                    f"received={heartbeat_state.get('received', 0)}",
                    flush=True,
                )
                current_sock.close()
                current_sock = None
                owns_current_sock = False
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        f"live capture window expired after socket close; "
                        f"reconnects={consecutive_failures}"
                    ) from exc
    finally:
        if current_sock is not None and current_sock is not original_sock and owns_current_sock:
            current_sock.close()
        args.duration = requested_duration


def _capture_realtime_socket(sock: ssl.SSLSocket, harness: Any, args: Any) -> int:
    interval_mode = bool(getattr(args, "realtime_interval", False))
    command = 3101 if interval_mode else 3004
    packet_kind = 3 if interval_mode else 4
    request_body = encode_realtime_lhb_request(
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
        start_time=int(getattr(args, "range_start", "0") or "0"),
        end_time=int(getattr(args, "range_end", "0") or "0"),
    )
    encrypted = harness.encode_aes_gcm(request_body)
    if not encrypted or harness.decode_aes_gcm(encrypted) != request_body:
        raise RuntimeError(f"native AES-GCM could not encode the command {command} request")

    # RealTimeChartsPresenter uses command 3101 / kind 3 for today's interval view;
    # the unfiltered quote list uses command 3004 / kind 4.
    time.sleep(1.0)
    sock.sendall(make_packet(packet_kind, 3, command, 1, body=encrypted))
    deadline = float(getattr(args, "_capture_deadline", time.monotonic() + args.duration))
    heartbeat_state = getattr(args, "_heartbeat_state", {})
    output_mode = "a" if getattr(args, "_resume_capture", False) else "w"
    raw_mode = "ab" if getattr(args, "_resume_capture", False) else "wb"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw_stream = None
    if args.raw_output:
        args.raw_output.parent.mkdir(parents=True, exist_ok=True)
        raw_stream = args.raw_output.open(raw_mode)
    snapshot_count = row_count = 0
    try:
        with args.output.open(output_mode, encoding="utf-8", newline="\n") as stream:
            while True:
                remaining = deadline - time.monotonic()
                if snapshot_count and remaining <= 0:
                    break
                if not snapshot_count and args.duration == 0:
                    remaining = args.timeout
                wait_for = args.timeout if not snapshot_count else min(args.timeout, remaining)
                packet = read_live_packet(sock, max(0.0, wait_for), heartbeat_state)
                if packet is None:
                    if snapshot_count and args.duration > 0:
                        continue
                    raise TimeoutError(f"no command {command} live-list response arrived before timeout")

                print(
                    f"recv subscription frame generation={getattr(args, '_connection_generation', 1)} "
                    f"kind={packet['kind']} command={packet['command']} seq={packet['sequence']} "
                    f"topic={packet.get('topic', '')!r} flags={packet['flags']} "
                    f"extension={packet['extension'].hex()} body_len={len(packet['body'])}",
                    flush=True,
                )
                decrypt_packet_body(harness, packet)
                if packet["command"] == command:
                    snapshot = parse_realtime_lhb_response(packet["body"])
                    snapshot["received_at"] = datetime.now(SHANGHAI).isoformat(timespec="seconds")
                    snapshot["command"] = command
                    snapshot["response_kind"] = packet["kind"]
                    snapshot["connection_generation"] = int(getattr(args, "_connection_generation", 1))
                    if interval_mode:
                        snapshot["requested_start_time"] = int(args.range_start)
                        snapshot["requested_end_time"] = int(args.range_end)
                    stream.write(json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n")
                    stream.flush()
                    if raw_stream:
                        raw_stream.write(struct.pack(">I", len(packet["body"])))
                        raw_stream.write(packet["body"])
                        raw_stream.flush()
                    snapshot_count += 1
                    row_count += len(snapshot["items"])
                    print(
                        f"command {command} snapshot={snapshot_count}; rows={len(snapshot['items'])}; "
                        f"total={snapshot['total']}; timestamp={snapshot['timestamp']}; "
                        f"saved={args.output}",
                        flush=True,
                    )
                elif packet["command"] == 201:
                    error_fields = parse_proto(packet["body"])
                    code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                    message = next((bytes(v).decode("utf-8", "replace")
                                    for f, w, v in error_fields if f == 2 and w == 2), "")
                    raise RuntimeError(
                        f"Kaipanla rejected command {command}: code={code}, message={message!r}, "
                        f"payload={packet['body'].hex()}"
                    )
                elif packet["command"] == 260:
                    raise ConnectionError(f"Kaipanla restarted the guest auth challenge during command {command}")
                if snapshot_count and time.monotonic() >= deadline:
                    break
    finally:
        if raw_stream:
            raw_stream.close()
    if not snapshot_count:
        raise RuntimeError(f"command {command} returned no realtime stock rows")
    print(f"captured {snapshot_count} snapshots / {row_count} stock rows", flush=True)
    print(
        f"socket heartbeat totals: sent={heartbeat_state.get('sent', 0)}; "
        f"received={heartbeat_state.get('received', 0)}",
        flush=True,
    )
    return 0


def _capture_auction_socket(sock: ssl.SSLSocket, harness: Any, args: Any) -> int:
    request_body = encode_da_ban_stock_list_request(
        pid_type=8,
        order_type=args.auction_order_type,
        sort_type=args.sort_type,
        index=args.start,
        count=args.count,
        cx_type=args.cx_type,
        st_type=args.st_type,
        zb_type=args.zb_type,
        cyb_type=args.cyb_type,
        kcb_type=args.kcb_type,
    )
    encrypted = harness.encode_aes_gcm(request_body)
    if not encrypted or harness.decode_aes_gcm(encrypted) != request_body:
        raise RuntimeError("native AES-GCM could not encode the command 2103 request")

    # Match the APK presenter: one command 2103 subscription per guest socket.
    time.sleep(1.0)
    sock.sendall(make_packet(4, 3, 2103, 1, body=encrypted))
    deadline = float(getattr(args, "_capture_deadline", time.monotonic() + args.duration))
    heartbeat_state = getattr(args, "_heartbeat_state", {})
    output_mode = "a" if getattr(args, "_resume_capture", False) else "w"
    raw_mode = "ab" if getattr(args, "_resume_capture", False) else "wb"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw_stream = None
    if args.raw_output:
        args.raw_output.parent.mkdir(parents=True, exist_ok=True)
        raw_stream = args.raw_output.open(raw_mode)
    snapshot_count = row_count = 0
    try:
        with args.output.open(output_mode, encoding="utf-8", newline="\n") as stream:
            while True:
                remaining = deadline - time.monotonic()
                if snapshot_count and remaining <= 0:
                    break
                if not snapshot_count and args.duration == 0:
                    remaining = args.timeout
                wait_for = args.timeout if not snapshot_count else min(args.timeout, remaining)
                packet = read_live_packet(sock, max(0.0, wait_for), heartbeat_state)
                if packet is None:
                    if snapshot_count and args.duration > 0:
                        continue
                    raise TimeoutError("no command 2103 auction-list response arrived before timeout")

                print(
                    f"recv subscription frame generation={getattr(args, '_connection_generation', 1)} "
                    f"kind={packet['kind']} command={packet['command']} seq={packet['sequence']} "
                    f"topic={packet.get('topic', '')!r} flags={packet['flags']} "
                    f"extension={packet['extension'].hex()} body_len={len(packet['body'])}",
                    flush=True,
                )
                decrypt_packet_body(harness, packet)
                if packet["command"] == 2103:
                    snapshot = parse_da_ban_stock_list_response(packet["body"])
                    if snapshot["pid_type"] != 8:
                        raise RuntimeError(
                            f"command 2103 returned pidType={snapshot['pid_type']}, expected 8"
                        )
                    if snapshot["order_type"] not in (0, args.auction_order_type):
                        raise RuntimeError(
                            f"command 2103 returned orderType={snapshot['order_type']}, "
                            f"expected {args.auction_order_type}"
                        )
                    snapshot["received_at"] = datetime.now(SHANGHAI).isoformat(timespec="seconds")
                    snapshot["command"] = 2103
                    snapshot["response_kind"] = packet["kind"]
                    snapshot["connection_generation"] = int(getattr(args, "_connection_generation", 1))
                    stream.write(json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n")
                    stream.flush()
                    if raw_stream:
                        raw_stream.write(struct.pack(">I", len(packet["body"])))
                        raw_stream.write(packet["body"])
                        raw_stream.flush()
                    snapshot_count += 1
                    row_count += len(snapshot["items"])
                    print(
                        f"command 2103 pidType=8 orderType={snapshot['order_type']} "
                        f"sortType={snapshot['sort_type']} snapshot={snapshot_count}; "
                        f"rows={len(snapshot['items'])}; maxSize={snapshot['max_size']}; "
                        f"indexes={len(snapshot['indexes'])}; saved={args.output}",
                        flush=True,
                    )
                elif packet["command"] == 201:
                    error_fields = parse_proto(packet["body"])
                    code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                    message = next((bytes(v).decode("utf-8", "replace")
                                    for f, w, v in error_fields if f == 2 and w == 2), "")
                    raise RuntimeError(
                        f"Kaipanla rejected command 2103: code={code}, message={message!r}, "
                        f"payload={packet['body'].hex()}"
                    )
                elif packet["command"] == 260:
                    raise ConnectionError("Kaipanla restarted the guest auth challenge during command 2103")
                if snapshot_count and time.monotonic() >= deadline:
                    break
    finally:
        if raw_stream:
            raw_stream.close()
    if not snapshot_count:
        raise RuntimeError("command 2103 returned no auction-list snapshot")
    print(f"captured {snapshot_count} auction snapshots / {row_count} stock rows", flush=True)
    print(
        f"socket heartbeat totals: sent={heartbeat_state.get('sent', 0)}; "
        f"received={heartbeat_state.get('received', 0)}",
        flush=True,
    )
    return 0


def _capture_limit_up_socket(sock: ssl.SSLSocket, harness: Any, args: Any) -> int:
    request_body = encode_limit_up_ladder_request(
        args.pid_type, args.order_type, args.ladder_sort_type,
    )
    encrypted = harness.encode_aes_gcm(request_body)
    if not encrypted or harness.decode_aes_gcm(encrypted) != request_body:
        raise RuntimeError(f"native AES-GCM could not encode the command {args.ladder_command} request")

    # Match SocketPresenter: one encrypted ladder subscription per socket.
    time.sleep(1.0)
    sock.sendall(make_packet(4, 3, args.ladder_command, 1, body=encrypted))
    deadline = float(getattr(args, "_capture_deadline", time.monotonic() + args.duration))
    heartbeat_state = getattr(args, "_heartbeat_state", {})
    output_mode = "a" if getattr(args, "_resume_capture", False) else "w"
    raw_mode = "ab" if getattr(args, "_resume_capture", False) else "wb"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw_stream = None
    if args.raw_output:
        args.raw_output.parent.mkdir(parents=True, exist_ok=True)
        raw_stream = args.raw_output.open(raw_mode)
    snapshot_count = row_count = 0
    try:
        with args.output.open(output_mode, encoding="utf-8", newline="\n") as stream:
            while True:
                remaining = deadline - time.monotonic()
                if snapshot_count and remaining <= 0:
                    break
                if not snapshot_count and args.duration == 0:
                    remaining = args.timeout
                wait_for = args.timeout if not snapshot_count else min(args.timeout, remaining)
                packet = read_live_packet(sock, max(0.0, wait_for), heartbeat_state)
                if packet is None:
                    if snapshot_count and args.duration > 0:
                        continue
                    raise TimeoutError(f"no command {args.ladder_command} ladder response arrived before timeout")
                print(
                    f"recv subscription frame generation={getattr(args, '_connection_generation', 1)} "
                    f"kind={packet['kind']} command={packet['command']} seq={packet['sequence']} "
                    f"topic={packet.get('topic', '')!r} flags={packet['flags']} "
                    f"extension={packet['extension'].hex()} body_len={len(packet['body'])}",
                    flush=True,
                )
                decrypt_packet_body(harness, packet)
                if packet["command"] == args.ladder_command:
                    snapshot = parse_limit_up_ladder_response(packet["body"])
                    if snapshot["pid_type"] != args.pid_type:
                        continue
                    snapshot["received_at"] = datetime.now(SHANGHAI).isoformat(timespec="seconds")
                    snapshot["command"] = args.ladder_command
                    snapshot["response_kind"] = packet["kind"]
                    snapshot["connection_generation"] = int(getattr(args, "_connection_generation", 1))
                    stream.write(json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n")
                    stream.flush()
                    if raw_stream:
                        raw_stream.write(struct.pack(">I", len(packet["body"])))
                        raw_stream.write(packet["body"])
                        raw_stream.flush()
                    snapshot_count += 1
                    row_count += len(snapshot["items"])
                    print(
                        f"command {args.ladder_command} pidType={snapshot['pid_type']} snapshot={snapshot_count}; "
                        f"rows={len(snapshot['items'])}; total={snapshot['total']}; "
                        f"indexes={len(snapshot['indexes'])}; saved={args.output}",
                        flush=True,
                    )
                elif packet["command"] == 201:
                    error_fields = parse_proto(packet["body"])
                    code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                    message = next((bytes(v).decode("utf-8", "replace")
                                    for f, w, v in error_fields if f == 2 and w == 2), "")
                    raise RuntimeError(
                        f"Kaipanla rejected command {args.ladder_command}: code={code}, message={message!r}, "
                        f"payload={packet['body'].hex()}"
                    )
                elif packet["command"] == 260:
                    raise ConnectionError(f"Kaipanla restarted the guest auth challenge during command {args.ladder_command}")
                if snapshot_count and time.monotonic() >= deadline:
                    break
    finally:
        if raw_stream:
            raw_stream.close()
    if not snapshot_count:
        raise RuntimeError(f"command {args.ladder_command} returned no snapshot for pidType={args.pid_type}")
    print(f"captured {snapshot_count} snapshots / {row_count} ladder stock rows", flush=True)
    print(
        f"socket heartbeat totals: sent={heartbeat_state.get('sent', 0)}; "
        f"received={heartbeat_state.get('received', 0)}",
        flush=True,
    )
    return 0


def _capture_stock_detail_socket(sock: ssl.SSLSocket, harness: Any, args: Any) -> int:
    stock_id = args.stock_detail
    requests = encode_stock_detail_requests(
        stock_id, kline_period=args.kline_period, kline_count=args.kline_count,
    )
    for command, _, body in requests:
        encrypted = harness.encode_aes_gcm(body)
        if not encrypted or harness.decode_aes_gcm(encrypted) != body:
            raise RuntimeError(f"native AES-GCM could not encode command {command}")

    # One socket carries one stock's detail subscriptions. Small spacing avoids
    # bursting command registrations while remaining a single initial request set.
    time.sleep(1.0)
    for sequence, (command, kind, body) in enumerate(requests, start=3):
        encrypted = harness.encode_aes_gcm(body)
        sock.sendall(make_packet(kind, sequence, command, 1, body=encrypted))
        time.sleep(0.12)

    expected = {command for command, _, _ in requests}
    received_commands: set[int] = set()
    snapshot_count = 0
    heartbeat_state = getattr(args, "_heartbeat_state", {})
    output_mode = "a" if getattr(args, "_resume_capture", False) else "w"
    raw_mode = "a" if getattr(args, "_resume_capture", False) else "w"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    raw_stream = None
    if args.raw_output:
        args.raw_output.parent.mkdir(parents=True, exist_ok=True)
        raw_stream = args.raw_output.open(raw_mode, encoding="utf-8", newline="\n")
    deadline = float(getattr(args, "_capture_deadline", time.monotonic() + args.duration))
    try:
        with args.output.open(output_mode, encoding="utf-8", newline="\n") as stream:
            while True:
                remaining = deadline - time.monotonic()
                if args.duration > 0 and remaining <= 0:
                    break
                if args.duration == 0 and received_commands >= expected:
                    break
                wait_for = min(args.timeout, remaining) if args.duration > 0 else args.timeout
                packet = read_live_packet(sock, max(0.0, wait_for), heartbeat_state)
                if packet is None:
                    if args.duration > 0 and snapshot_count:
                        continue
                    if args.duration == 0 and snapshot_count:
                        break
                    raise TimeoutError("no single-stock detail response arrived before timeout")

                print(
                    f"recv subscription frame generation={getattr(args, '_connection_generation', 1)} "
                    f"kind={packet['kind']} command={packet['command']} seq={packet['sequence']} "
                    f"topic={packet.get('topic', '')!r} flags={packet['flags']} "
                    f"extension={packet['extension'].hex()} body_len={len(packet['body'])}",
                    flush=True,
                )
                decrypt_packet_body(harness, packet)
                if packet["command"] in expected:
                    parsed = parse_stock_detail_response(packet["command"], packet["body"])
                    response_stock = str(parsed.get("stock_id") or "")
                    if response_stock and response_stock != stock_id:
                        raise RuntimeError(
                            f"command {packet['command']} returned stock {response_stock}, requested {stock_id}"
                        )
                    snapshot = {
                        "command": packet["command"],
                        "response_kind": packet["kind"],
                        "received_at": datetime.now(SHANGHAI).isoformat(timespec="milliseconds"),
                        "stock_id": stock_id,
                        "connection_generation": int(getattr(args, "_connection_generation", 1)),
                        "data": parsed,
                    }
                    stream.write(json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n")
                    stream.flush()
                    if raw_stream:
                        raw_stream.write(json.dumps({
                            "command": packet["command"],
                            "received_at": snapshot["received_at"],
                            "connection_generation": snapshot["connection_generation"],
                            "body_hex": packet["body"].hex(),
                        }, separators=(",", ":")) + "\n")
                        raw_stream.flush()
                    received_commands.add(packet["command"])
                    snapshot_count += 1
                    print(
                        f"stock={stock_id} command={packet['command']} response={snapshot_count}; "
                        f"rows={len(parsed.get('items', []))}; received={len(received_commands)}/{len(expected)}",
                        flush=True,
                    )
                elif packet["command"] == 201:
                    error_fields = parse_proto(packet["body"])
                    code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                    message = next((bytes(v).decode("utf-8", "replace")
                                    for f, w, v in error_fields if f == 2 and w == 2), "")
                    raise RuntimeError(
                        f"Kaipanla rejected a stock-detail command: code={code}, message={message!r}"
                    )
                elif packet["command"] == 260:
                    raise ConnectionError("Kaipanla restarted the guest auth challenge during stock-detail capture")
                if args.duration == 0 and received_commands >= expected:
                    break
    finally:
        if raw_stream:
            raw_stream.close()
    if not snapshot_count:
        raise RuntimeError(f"no stock-detail responses were returned for {stock_id}")
    missing = sorted(expected - received_commands)
    print(
        f"captured {snapshot_count} stock-detail responses; "
        f"commands_received={sorted(received_commands)}; missing={missing}",
        flush=True,
    )
    print(
        f"socket heartbeat totals: sent={heartbeat_state.get('sent', 0)}; "
        f"received={heartbeat_state.get('received', 0)}",
        flush=True,
    )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=SERVER_HOST)
    parser.add_argument("--port", type=int, default=SERVER_PORT)
    parser.add_argument("--device-id", default=str(uuid.uuid4()))
    parser.add_argument("--output", type=Path, default=HERE.parent / "guest_board_response.bin")
    parser.add_argument("--hierarchy-output", type=Path,
                        default=HERE.parents[2] / "kaipanla_socket_plate_hierarchy.csv")
    parser.add_argument("--children-output", type=Path,
                        default=HERE.parents[2] / "kaipanla_socket_plate_children.csv")
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--stock-id", help="query a stock's related plates using APK command 2010")
    parser.add_argument("--realtime-stocks", action="store_true",
                        help="capture APK command 3004 live 个股 quote-list updates")
    parser.add_argument("--realtime-interval", action="store_true",
                        help="capture APK command 3101 个股 quote-list updates for a selected time interval")
    parser.add_argument("--range-start", default="",
                        help="command 3101 interval start time in HHMM, e.g. 0925")
    parser.add_argument("--range-end", default="",
                        help="command 3101 interval end time in HHMM, e.g. 0930")
    parser.add_argument("--auction-bidding", action="store_true",
                        help="capture APK command 2103 打板竞价 stock-list updates")
    parser.add_argument("--limit-up-ladder", action="store_true",
                        help="capture APK command 2120/2121 live limit-up or broken-board ladder updates")
    parser.add_argument("--ladder-command", type=int, choices=(2120, 2121), default=2120,
                        help="APK ladder command: 2120 limit-up, 2121 broken-board")
    parser.add_argument("--stock-detail", help="subscribe to one stock's APK quote-detail streams")
    parser.add_argument("--kline-period", type=int, default=1,
                        help="APK Kline period for commands 2400/2402 (default: 1)")
    parser.add_argument("--kline-count", type=int, default=120,
                        help="historical command 2402 rows (default: 120)")
    parser.add_argument("--pid-type", type=int, choices=(1, 2, 3, 4, 5), default=1,
                        help="command 2120/2121 ladder group matching the APK tabs")
    parser.add_argument("--order-type", type=int, default=4,
                        help="APK command 2120/2121 sort metric code (default matches the app)")
    parser.add_argument("--ladder-sort-type", type=int, choices=(0, 1), default=0,
                        help="APK command 2120/2121 sort direction")
    parser.add_argument("--raw-output", type=Path,
                        help="optional length-prefixed raw protobuf frames for live Socket commands")
    parser.add_argument("--auction-order-type", type=int, default=18,
                        help="APK command 2103 metric code; 18 is 涨停委买额")
    parser.add_argument("--quota-type", type=int, default=0)
    parser.add_argument("--sort-type", type=int, choices=(0, 1), default=1)
    parser.add_argument("--limit-type", type=int, default=0)
    parser.add_argument("--start", type=int, default=0)
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--cx-type", type=int, default=0)
    parser.add_argument("--st-type", type=int, default=0)
    parser.add_argument("--zb-type", type=int, default=0)
    parser.add_argument("--cyb-type", type=int, default=0)
    parser.add_argument("--kcb-type", type=int, default=0)
    parser.add_argument("--bjs-type", type=int, default=1)
    parser.add_argument("--index-type", default="")
    parser.add_argument("--duration", type=float, default=30.0,
                        help="keep the single socket subscription open this many seconds; 0 waits for one response")
    args = parser.parse_args()

    if sum((bool(args.stock_id), args.realtime_stocks, args.realtime_interval,
            args.auction_bidding, args.limit_up_ladder,
            bool(args.stock_detail))) > 1:
        parser.error("Socket capture modes are mutually exclusive")
    if (args.realtime_stocks or args.realtime_interval) and (
        args.count < 1 or args.start < 0 or args.duration < 0
    ):
        parser.error("command 3004 requires count >= 1, start >= 0 and duration >= 0")
    if args.realtime_interval:
        if not (args.range_start.isdigit() and len(args.range_start) == 4
                and args.range_end.isdigit() and len(args.range_end) == 4):
            parser.error("command 3101 requires --range-start and --range-end in HHMM format")
        start_hhmm, end_hhmm = int(args.range_start), int(args.range_end)
        if (start_hhmm // 100 > 23 or start_hhmm % 100 > 59
                or end_hhmm // 100 > 23 or end_hhmm % 100 > 59
                or start_hhmm >= end_hhmm):
            parser.error("command 3101 interval times must be valid and start before end")
    if args.auction_bidding and (
        args.count < 1 or args.start < 0 or args.duration < 0 or args.auction_order_type < 0
    ):
        parser.error("command 2103 requires count >= 1, start >= 0, duration >= 0, and order-type >= 0")
    if args.limit_up_ladder and (args.duration < 0 or args.order_type < 0):
        parser.error("command 2120/2121 requires duration >= 0 and order-type >= 0")
    if args.stock_detail and (args.duration < 0 or args.kline_period < 1 or args.kline_count < 1):
        parser.error("stock detail requires duration >= 0, kline-period >= 1 and kline-count >= 1")

    harness = load_signer()
    harness.init_asset()
    context, _ = load_mtls_context()
    raw = socket.create_connection((args.host, args.port), timeout=args.timeout)
    raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    raw.settimeout(args.timeout)
    try:
        with context.wrap_socket(raw, server_hostname=TLS_SNI) as sock:
            print(f"TLS connected: {args.host}:{args.port}; {sock.version()}; {sock.cipher()[0]}")
            # The server pushes command 260 immediately after TLS. The APK sends
            # its first client packet only after handling that challenge.
            ext = b"\x02" + struct.pack(">H", 2301)
            challenge_packet = None
            for _ in range(8):
                packet = read_packet(sock)
                print(f"recv kind={packet['kind']} cmd={packet['command']} len={len(packet['body'])} seq={packet['sequence']}")
                if packet["command"] == 260:
                    challenge_packet = packet
                    break
            if challenge_packet is None:
                raise RuntimeError("server did not send command 260 challenge")

            challenge_fields = {field: value for field, wire, value in parse_proto(challenge_packet["body"])}
            server_time = int(challenge_fields.get(1, 0))
            challenge = bytes(challenge_fields.get(2, b"")).decode("utf-8")
            code_type = int(challenge_fields.get(3, 0))
            if not challenge or not server_time:
                raise RuntimeError(f"malformed auth challenge: time={server_time}, challenge_len={len(challenge)}")
            signature = harness.sign(challenge, args.device_id, "99", str(server_time))
            if not signature or not any(signature):
                raise RuntimeError(f"native signer returned unexpected signature ({len(signature)} bytes)")
            print(f"challenge received: serverTime={server_time}, codeType={code_type}, challengeLen={len(challenge)}")
            print(f"using guest device id {args.device_id}; generated {len(signature)}-byte signature")
            auth_plain = auth_request(args.device_id, signature)
            auth = harness.encode_aes_gcm(auth_plain)
            if not auth or not any(auth):
                raise RuntimeError("native AES-GCM packet encoder returned no ciphertext")
            decoded_auth = harness.decode_aes_gcm(auth)
            if decoded_auth != auth_plain:
                raise RuntimeError(f"native AES-GCM round trip mismatch: {len(auth_plain)} -> {len(auth)} -> {len(decoded_auth)}")
            print(f"AES-GCM wrapped AuthReq: {len(auth_plain)} -> {len(auth)} bytes")
            # rc1 starts at 1, so this first outgoing kind-3 packet gets seq=2.
            sock.sendall(make_packet(3, 2, 610, (2 << 3) | 1, body=auth))

            auth_ok = False
            for _ in range(8):
                packet = read_packet(sock)
                decrypt_packet_body(harness, packet)
                print(f"recv kind={packet['kind']} cmd={packet['command']} len={len(packet['body'])} seq={packet['sequence']}")
                if packet["command"] == 201:
                    error_fields = parse_proto(packet["body"])
                    code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                    message = next((bytes(v).decode("utf-8", "replace") for f, w, v in error_fields if f == 2 and w == 2), "")
                    raise RuntimeError(f"Kaipanla rejected guest auth: code={code}, message={message!r}, payload={packet['body'].hex()}")
                if packet["command"] in (601, 610):
                    fields = parse_proto(packet["body"])
                    server_ip = next((bytes(v).decode("utf-8", "replace") for f, w, v in fields if f == 1 and w == 2), "")
                    print(f"auth response received; serverIP={server_ip or '(not supplied)'}")
                    auth_ok = True
                    break
                if packet["command"] == 260:
                    print("server restarted the auth challenge")
                    break
            if not auth_ok:
                raise RuntimeError("did not receive successful auth response")

            if args.realtime_stocks or args.realtime_interval:
                return run_live_capture_with_reconnect(
                    sock, harness, context, args, _capture_realtime_socket,
                )

            if args.auction_bidding:
                return run_live_capture_with_reconnect(
                    sock, harness, context, args, _capture_auction_socket,
                )

            if args.limit_up_ladder:
                return run_live_capture_with_reconnect(
                    sock, harness, context, args, _capture_limit_up_socket,
                )

            if args.stock_detail:
                return run_live_capture_with_reconnect(
                    sock, harness, context, args, _capture_stock_detail_socket,
                )

            if args.stock_id:
                time.sleep(1.0)
                request_body = pb_string(1, args.stock_id)
                request_wire = harness.encode_aes_gcm(request_body)
                if not request_wire or harness.decode_aes_gcm(request_wire) != request_body:
                    raise RuntimeError("native AES-GCM could not encode the stock related-plate request")
                sock.sendall(make_packet(4, 3, 2010, 1, body=request_wire))
                for _ in range(12):
                    packet = read_packet(sock)
                    decrypt_packet_body(harness, packet)
                    print(f"recv kind={packet['kind']} cmd={packet['command']} len={len(packet['body'])} seq={packet['sequence']}")
                    if packet["command"] == 2010:
                        args.output.parent.mkdir(parents=True, exist_ok=True)
                        args.output.write_bytes(packet["body"])
                        response = parse_stock_related_plate_response(packet["body"])
                        if response["stock_id"] and response["stock_id"] != args.stock_id:
                            raise RuntimeError(
                                f"Kaipanla returned stock {response['stock_id']} for requested {args.stock_id}"
                            )
                        print(
                            f"saved command 2010 response: {args.output}; "
                            f"stock={response['stock_id'] or args.stock_id}; "
                            f"items={len(response['items'])}; maxSize={response['max_size']}; "
                            f"indexes={response['indexes']}"
                        )
                        return 0
                    if packet["command"] == 201:
                        error_fields = parse_proto(packet["body"])
                        code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                        message = next((bytes(v).decode("utf-8", "replace")
                                        for f, w, v in error_fields if f == 2 and w == 2), "")
                        raise RuntimeError(
                            f"Kaipanla rejected command 2010: code={code}, message={message!r}, "
                            f"payload={packet['body'].hex()}"
                        )
                    if packet["command"] == 260:
                        raise RuntimeError("Kaipanla restarted the guest auth challenge before command 2010")
                raise RuntimeError(f"no command 2010 response for stock {args.stock_id}")

            # VersionReq.version=0 is omitted by proto3; p61 defaults to body encryption.
            version_req = b""
            version_wire = harness.encode_aes_gcm(version_req)
            if not version_wire or harness.decode_aes_gcm(version_wire) != version_req:
                raise RuntimeError("native AES-GCM could not encode the empty VersionReq body")
            sock.sendall(make_packet(4, 3, 2301, (1 << 3) | 1, body=version_wire, extension=ext))
            for _ in range(12):
                packet = read_packet(sock)
                decrypt_packet_body(harness, packet)
                print(f"recv kind={packet['kind']} cmd={packet['command']} len={len(packet['body'])} seq={packet['sequence']}")
                if packet["command"] == 2301:
                    args.output.write_bytes(packet["body"])
                    fields = parse_proto(packet["body"])
                    print(f"saved 2301 payload: {args.output} ({len(packet['body'])} bytes)")
                    response_values = {field: value for field, wire, value in fields if wire != 2}
                    data_url = next((bytes(value).decode("utf-8", "replace")
                                     for field, wire, value in fields if field == 7 and wire == 2), "")
                    if not data_url:
                        raise RuntimeError("2301 response did not include a full-list dataUrl")
                    parsed_url = urlsplit(data_url)
                    if parsed_url.scheme != "https" or parsed_url.hostname != "appimgcdn.kaipanla.com":
                        raise RuntimeError(f"refusing non-Kaipanla plate data URL: {data_url}")
                    time.sleep(1.0)
                    request = Request(data_url, headers={"User-Agent": "Kaipanla/6.4.20.1 Android"})
                    with urlopen(request, timeout=args.timeout) as response:
                        dataset = response.read()
                    data_path = args.output.with_name(
                        f"kaipanla_plate_{int(response_values.get(2, 0))}.data")
                    data_path.write_bytes(dataset)
                    dataset_type, dataset_timestamp, rows = parse_plate_dataset(dataset)
                    child_count, missing_parent_count = save_hierarchy(
                        rows, args.hierarchy_output, args.children_output)
                    print(f"saved plate dataset: {data_path} ({len(dataset)} bytes), "
                          f"type={dataset_type}, timestamp={dataset_timestamp}")
                    print(f"exported {len(rows)} plates ({child_count} children; "
                          f"{missing_parent_count} unresolved parents): "
                          f"{args.hierarchy_output}")
                    print(f"exported child-only mapping: {args.children_output}")
                    for field, wire, value in fields:
                        if wire == 2:
                            printable = bytes(value).decode("utf-8", "replace")
                            if field == 7:
                                print(f"dataUrl={printable}")
                            elif printable and all(ch.isprintable() for ch in printable[:80]):
                                print(f"protobuf field {field}: {printable[:160]}")
                    return 0
                if packet["command"] == 260:
                    raise RuntimeError("guest auth was not accepted; server sent a new challenge")
                if packet["command"] == 201:
                    error_fields = parse_proto(packet["body"])
                    code = next((int(v) for f, w, v in error_fields if f == 1 and w == 0), None)
                    message = next((bytes(v).decode("utf-8", "replace") for f, w, v in error_fields if f == 2 and w == 2), "")
                    raise RuntimeError(f"2301 board request rejected: code={code}, message={message!r}, payload={packet['body'].hex()}")
            raise RuntimeError("no 2301 board-list response arrived after guest auth")
    finally:
        try:
            raw.close()
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
