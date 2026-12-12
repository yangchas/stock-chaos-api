from __future__ import annotations

import struct
import unittest

import kaipanla_plate
from kaipanla_plate import socket_proto
from kaipanla_plate._challenge.native.kaipanla_guest_challenge import (
    parse_stock_detail_response,
    varint,
)


def _pb_bytes(field: int, value: bytes) -> bytes:
    return varint((field << 3) | 2) + varint(len(value)) + value


def _pb_str(field: int, value: str) -> bytes:
    return _pb_bytes(field, value.encode("utf-8"))


def _pb_int(field: int, value: int) -> bytes:
    if value < 0:
        value = (1 << 64) + value
    return varint(field << 3) + varint(value)


def _pb_float(field: int, value: float) -> bytes:
    return varint((field << 3) | 5) + struct.pack("<f", value)


def _kline_payload(stock_id: str, bars: list[tuple[int, int, int, int]]) -> bytes:
    items = b""
    for day, close_raw, turnover, main_net in bars:
        item = b"".join((
            _pb_int(1, day),
            _pb_int(2, 0),
            _pb_int(3, close_raw - 1000),
            _pb_int(4, close_raw),
            _pb_int(5, close_raw + 1000),
            _pb_int(6, close_raw - 2000),
            _pb_int(7, 123456),
            _pb_int(8, turnover),
            _pb_float(9, 1.25),
            _pb_int(10, main_net),
        ))
        items += _pb_bytes(20, item)
    return _pb_str(1, stock_id) + _pb_int(2, 1) + _pb_int(3, 0) + items


class _FakeHarness:
    def sign(self, chal: str, dev: str, kind: str, stime: str) -> bytes:
        return b"sig"

    def encode_aes_gcm(self, data: bytes) -> bytes:
        return data

    def decode_aes_gcm(self, data: bytes) -> bytes:
        return data


class _FakeSocket:
    def __init__(self, pages: dict[int, bytes]) -> None:
        self.pages = pages
        self.rx = bytearray(socket_proto.make_packet(3, 0, 260, 1, body=_pb_int(1, 1796880000) + _pb_str(2, "chal")))
        self.closed = False

    def recv(self, n: int) -> bytes:
        if not self.rx:
            return b""
        chunk = bytes(self.rx[:n])
        del self.rx[:n]
        return chunk

    def sendall(self, data: bytes) -> None:
        cmd = struct.unpack(">H", data[7:9])[0]
        ext_len = struct.unpack(">H", data[10:12])[0]
        body = data[12 + ext_len:]
        if cmd == 610:
            self.rx.extend(socket_proto.make_packet(3, 0, 610, 0, body=b""))
        elif cmd == 2402:
            req = {f: v for f, _w, v in socket_proto.parse_proto(body)}
            offset = int(req.get(4, 0))
            payload = self.pages.get(offset, _kline_payload("801001", []))
            self.rx.extend(socket_proto.make_packet(3, 0, 2402, 0, body=payload))

    def close(self) -> None:
        self.closed = True


class KlineHistoryTests(unittest.TestCase):
    def test_encode_kline_history_request_validation(self) -> None:
        encoded = socket_proto.encode_kline_history_request("801001", kline_period=1, offset=120, count=500)
        parsed = {f: v for f, _w, v in socket_proto.parse_proto(encoded)}
        self.assertEqual(parsed, {1: b"801001", 2: 1, 4: 120, 5: 500})
        for kwargs in (
            {"stock_id": ""},
            {"stock_id": "801001", "count": 0},
            {"stock_id": "801001", "count": 1001},
            {"stock_id": "801001", "offset": -1},
            {"stock_id": "801001", "kline_period": 0},
        ):
            with self.assertRaises(ValueError):
                socket_proto.encode_kline_history_request(**kwargs)

    def test_parse_kline_decodes_signed_main_net_yuan(self) -> None:
        payload = _kline_payload("801001", [(20261211, 32627540, 714965402883, -3275756770)])
        parsed = parse_stock_detail_response(2402, payload)
        self.assertEqual(parsed["stock_id"], "801001")
        self.assertEqual(parsed["items"][0]["main_net_yuan"], -3275756770)

    def test_fetch_kline_history_paginates_and_deduplicates(self) -> None:
        pages = {
            0: _kline_payload("801001", [
                (20261211, 32627540, 700, -3275756770),
                (20261210, 32200000, 650, 1200000000),
            ]),
            2: _kline_payload("801001", [
                (20261210, 32200000, 650, 1200000000),  # duplicate boundary bar
                (20261209, 31900000, 600, -500000000),
            ]),
        }
        fake_sock = _FakeSocket(pages)
        result = kaipanla_plate.fetch_kline_history(
            "801001",
            count=3,
            page_size=2,
            harness=_FakeHarness(),
            socket_factory=lambda: fake_sock,
        )
        self.assertTrue(fake_sock.closed)
        self.assertEqual(result["stock_id"], "801001")
        self.assertEqual(result["pages"], 2)
        self.assertEqual(result["count"], 3)
        self.assertEqual([item["date"] for item in result["items"]], ["2026-12-11", "2026-12-10", "2026-12-09"])
        self.assertAlmostEqual(result["items"][0]["close"], 3262.754, places=4)
        self.assertEqual(result["items"][0]["main_net_yuan"], -3275756770)
        self.assertEqual(result["items"][1]["main_net_yuan"], 1200000000)


if __name__ == "__main__":
    unittest.main()
