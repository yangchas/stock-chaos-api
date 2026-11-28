from __future__ import annotations

import csv
import json
import struct
import tempfile
import unittest
from pathlib import Path

from kaipanla_plate._challenge.native.kaipanla_guest_challenge import (
    encode_stock_detail_requests,
    parse_proto,
    parse_stock_detail_response,
    varint,
)
from kaipanla_plate.stock_detail import StockDetailCollector


def pb_bytes(field: int, value: bytes) -> bytes:
    return varint((field << 3) | 2) + varint(len(value)) + value


def pb_string(field: int, value: str) -> bytes:
    return pb_bytes(field, value.encode("utf-8"))


def pb_int(field: int, value: int) -> bytes:
    return varint(field << 3) + varint(value)


def pb_float(field: int, value: float) -> bytes:
    return varint((field << 3) | 5) + struct.pack("<f", value)


class StockDetailProtocolTests(unittest.TestCase):
    def test_request_set_matches_apk_subscription_and_history_shapes(self) -> None:
        requests = encode_stock_detail_requests("600519", kline_period=1, kline_count=60)
        self.assertEqual([item[0] for item in requests], [2005, 2010, 2011, 2015, 2001, 2002, 2400, 2402])
        self.assertTrue(all(kind == 4 for _, kind, _ in requests[:-1]))
        self.assertEqual(requests[-1][1], 3)
        self.assertEqual(parse_proto(requests[0][2]), [(1, 2, b"600519")])
        live_kline = next(body for command, _, body in requests if command == 2400)
        self.assertEqual(parse_proto(live_kline), [(1, 2, b"600519"), (2, 0, 1)])
        history = {field: value for field, wire, value in parse_proto(requests[-1][2])}
        self.assertEqual(history, {1: b"600519", 2: 1, 4: 0, 5: 60})
        with self.assertRaises(ValueError):
            encode_stock_detail_requests("bad code")

    def test_quote_parser_normalizes_quote_and_ten_level_book(self) -> None:
        level = pb_int(1, 123450) + pb_int(2, 1) + pb_int(3, 900) + pb_int(4, 1234)
        wt = b"".join((pb_int(1, 50), pb_int(2, 300), pb_int(3, 400),
                       pb_int(5, 5000), pb_bytes(6, level), pb_int(7, 6000),
                       pb_bytes(8, level)))
        response = b"".join((
            pb_string(1, "600519"), pb_string(2, "贵州茅台"), pb_int(10, 20261120),
            pb_int(11, 145500000), pb_int(12, 0), pb_int(13, 14600000),
            pb_int(14, 14700000), pb_float(22, 3.5), pb_bytes(50, wt),
        ))
        parsed = parse_stock_detail_response(2005, response)
        self.assertEqual(parsed["stock_name"], "贵州茅台")
        self.assertEqual(parsed["latest_raw"], 14700000)
        self.assertEqual(parsed["book"]["bids"][0]["price_raw"], 123450)
        self.assertEqual(parsed["book"]["asks"][0]["volume_raw"], 900)
        self.assertAlmostEqual(parsed["amplitude_raw"], 3.5)

    def test_plate_flow_timeline_orderbook_and_kline_parsers(self) -> None:
        plate = b"".join((pb_string(1, "BK001"), pb_string(2, "测试板块"),
                           pb_float(3, 1.25), pb_string(4, "600519"),
                           pb_string(5, "贵州茅台"), pb_float(6, 2.5), pb_int(7, 1)))
        parsed_plate = parse_stock_detail_response(2010, pb_string(1, "600519") + pb_bytes(2, plate))
        self.assertEqual(parsed_plate["items"][0]["plate_id"], "BK001")
        self.assertAlmostEqual(parsed_plate["items"][0]["plate_inc_rate"], 1.25)

        flow = b"".join((pb_string(10, "09:31"), pb_float(8, 100.0), pb_float(9, -40.0)))
        parsed_flow = parse_stock_detail_response(
            2011, pb_string(1, "600519") + pb_string(2, "2026-11-20") + pb_int(3, 1) + pb_bytes(4, flow)
        )
        self.assertEqual(parsed_flow["items"][0]["main_net_raw"], 60.0)

        price_item = pb_int(1, 93000000) + pb_int(2, 14700000) + pb_int(3, 14690000)
        price = parse_stock_detail_response(2001, pb_string(1, "600519") + pb_int(2, 20261120) + pb_int(9, 1) + pb_bytes(10, price_item))
        self.assertEqual(price["items"][0]["latest_raw"], 14700000)
        vol_item = pb_int(1, 93000000) + pb_int(2, 1200) + pb_int(3, 345600) + pb_int(4, 1)
        volume = parse_stock_detail_response(2002, pb_string(1, "600519") + pb_int(2, 20261120) + pb_int(9, 1) + pb_bytes(10, vol_item))
        self.assertEqual(volume["items"][0]["turnover_raw"], 345600)

        wt_level = pb_int(1, 14690000) + pb_int(3, 88)
        wt_item = b"".join((pb_int(1, 930), pb_int(2, 30), pb_int(3, 40),
                            pb_int(4, 500), pb_int(5, 600), pb_bytes(6, wt_level),
                            pb_bytes(7, wt_level)))
        orderbook = parse_stock_detail_response(2015, pb_string(1, "600519") + pb_int(2, 1) + pb_bytes(10, wt_item))
        self.assertEqual(orderbook["items"][0]["bids"][0]["volume_raw"], 88)

        candle = b"".join((pb_int(1, 20261120), pb_int(2, 0), pb_int(3, 100),
                           pb_int(4, 110), pb_int(5, 115), pb_int(6, 95), pb_int(7, 1000),
                           pb_int(8, 2000), pb_float(9, 0.5), pb_int(10, 75)))
        kline = parse_stock_detail_response(2402, pb_string(1, "600519") + pb_int(2, 1) + pb_bytes(20, candle))
        self.assertEqual(kline["items"][0]["close_raw"], 110)
        self.assertEqual(kline["items"][0]["extra_10_raw"], 75)


class StockDetailCollectorTests(unittest.TestCase):
    def test_applies_plate_deltas_merges_intraday_fields_and_writes_stable_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            collector = StockDetailCollector("600519", root, "2026-11-23T09:30:00+08:00")
            try:
                collector.accept({
                    "command": 2005, "stock_id": "600519", "received_at": "2026-11-23T09:30:00+08:00",
                    "data": {"stock_id": "600519", "stock_name": "贵州茅台", "day": 20261123,
                             "latest_raw": 14700000, "book": {"bids": [{"price_raw": 14699900}], "asks": []}},
                })
                first = {"plate_id": "A", "plate_name": "板块A", "plate_inc_rate": 1.0}
                second = {"plate_id": "B", "plate_name": "板块B", "plate_inc_rate": 2.0}
                collector.accept({
                    "command": 2010, "stock_id": "600519", "received_at": "2026-11-23T09:30:01+08:00",
                    "data": {"stock_id": "600519", "items": [first, second], "indexes": [], "max_size": 2},
                })
                updated = {"plate_id": "B", "plate_name": "板块B", "plate_inc_rate": 3.0}
                collector.accept({
                    "command": 2010, "stock_id": "600519", "received_at": "2026-11-23T09:30:02+08:00",
                    "data": {"stock_id": "600519", "items": [updated], "indexes": [1], "max_size": 2},
                })
                collector.accept({
                    "command": 2011, "stock_id": "600519", "received_at": "2026-11-23T09:30:03+08:00",
                    "data": {"stock_id": "600519", "day": "2026-11-23", "items": [
                        {"time": "09:31", "main_buy_raw": 100.0, "main_sell_raw": -25.0, "main_net_raw": 75.0},
                    ]},
                })
                collector.accept({
                    "command": 2001, "stock_id": "600519", "received_at": "2026-11-23T09:30:04+08:00",
                    "data": {"stock_id": "600519", "day": 20261123, "items": [
                        {"time": "09:31", "latest_raw": 14710000, "average_raw": 14705000},
                    ]},
                })
                collector.accept({
                    "command": 2002, "stock_id": "600519", "received_at": "2026-11-23T09:30:05+08:00",
                    "data": {"stock_id": "600519", "day": 20261123, "items": [
                        {"time": "09:31", "volume_raw": 88, "turnover_raw": 1299, "color_code": 1},
                    ]},
                })
                with (root / "stock_detail_600519_plates.csv").open(encoding="utf-8-sig", newline="") as stream:
                    plate_rows = list(csv.DictReader(stream))
                self.assertEqual(len(plate_rows), 2)
                self.assertEqual(plate_rows[1]["板块涨跌幅原始值"], "3.0")
                with (root / "stock_detail_600519_timeline.csv").open(encoding="utf-8-sig", newline="") as stream:
                    timeline_rows = list(csv.DictReader(stream))
                self.assertEqual(timeline_rows[0]["最新价原始值"], "14710000")
                self.assertEqual(timeline_rows[0]["成交额原始值"], "1299")
                with (root / "stock_detail_600519_quote_latest.csv").open(encoding="utf-8-sig", newline="") as stream:
                    quote_rows = list(csv.DictReader(stream))
                self.assertEqual(json.loads(quote_rows[0]["买盘JSON"])[0]["price_raw"], 14699900)
                manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
                self.assertEqual(manifest["datasets"]["stock_detail_600519"]["rows"]["plates"], 2)
                events = [json.loads(line) for line in (root / "stock_detail_600519_events.jsonl").read_text(encoding="utf-8").splitlines()]
                self.assertEqual(events[-1]["command"], 2002)
                self.assertTrue(events[-1]["changes"])
            finally:
                collector.close()


if __name__ == "__main__":
    unittest.main()
