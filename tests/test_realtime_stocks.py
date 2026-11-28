from __future__ import annotations

import json
import struct
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from kaipanla_plate._challenge.native.kaipanla_guest_challenge import (
    encode_realtime_lhb_request,
    parse_proto,
    parse_realtime_lhb_response,
    pb_int,
    pb_string,
    varint,
)
from kaipanla_plate.challenge import fetch_realtime_stock_quotes
from kaipanla_plate.schema import REALTIME_STOCK_COLUMNS, SCHEMA_VERSION
from kaipanla_plate.sync import _sync_realtime_stocks


def pb_bytes(field: int, value: bytes) -> bytes:
    return varint((field << 3) | 2) + varint(len(value)) + value


def pb_float(field: int, value: float) -> bytes:
    return varint((field << 3) | 5) + struct.pack("<f", value)


class RealtimeProtocolTests(unittest.TestCase):
    def test_request_encodes_paging_filters_and_index_type(self) -> None:
        encoded = encode_realtime_lhb_request(
            quota_type=2,
            sort_type=3,
            limit_type=1,
            start=30,
            count=50,
            st_type=1,
            index_type="auction",
        )
        decoded = {
            field: value if wire == 0 else bytes(value).decode("utf-8")
            for field, wire, value in parse_proto(encoded)
        }
        self.assertEqual(decoded[1], 2)
        self.assertEqual(decoded[2], 3)
        self.assertEqual(decoded[4], 1)
        self.assertEqual(decoded[5], 1)
        self.assertEqual(decoded[20], 30)
        self.assertEqual(decoded[21], 50)
        self.assertEqual(decoded[10], "auction")

    def test_response_keeps_dynamic_headers_and_quote_arrays(self) -> None:
        quote_values = [f"q{index}" for index in range(37)]
        bid_quotas = b"".join((
            pb_bytes(1, b"price-line"), pb_float(2, -2.11), pb_int(3, 1234),
            pb_float(4, 1.07), pb_int(5, 210500000),
        ))
        item = b"".join((
            pb_string(1, "301313"),
            pb_string(2, "凡拓数创"),
            pb_int(3, 0),
            *(pb_string(100, value) for value in quote_values),
            pb_string(101, "0.52"),
            pb_string(150, "首板"),
            pb_bytes(200, bid_quotas),
            varint((14 << 3) | 5) + struct.pack("<f", 1.5),
        ))
        response = b"".join((
            pb_int(1, 2), pb_int(2, 1), pb_int(21, 30),
            pb_int(30, 1), pb_int(34, 123456),
            pb_string(33, "2026-11-22"),
            pb_bytes(40, b"\x01\x03"),
            pb_string(50, "涨幅"), pb_string(50, "成交额"),
            pb_bytes(41, item),
        ))

        parsed = parse_realtime_lhb_response(response)
        self.assertEqual(parsed["total"], 1)
        self.assertEqual(parsed["days"], ["2026-11-22"])
        self.assertEqual(parsed["indexes"], [1, 3])
        self.assertEqual(parsed["index_names"], ["涨幅", "成交额"])
        self.assertEqual(parsed["items"][0]["stock_id"], "301313")
        self.assertEqual(parsed["items"][0]["quotas"], quote_values)
        self.assertAlmostEqual(parsed["items"][0]["bid_quotas"]["vol_ratio"], 1.07, places=5)
        self.assertEqual(parsed["items"][0]["bid_quotas"]["turnover"], 210500000)
        self.assertAlmostEqual(parsed["items"][0]["bid_quotas"]["inc_rate"], -2.11, places=5)
        self.assertEqual(parsed["items"][0]["bid_quotas"]["price_line_raw_hex"], b"price-line".hex())
        self.assertEqual(parsed["items"][0]["bid_quotas_raw_hex"], bid_quotas.hex())
        self.assertAlmostEqual(parsed["items"][0]["index_contribution"], 1.5)


class RealtimeCsvTests(unittest.TestCase):
    def test_sync_writes_stable_csv_and_manifest_without_network(self) -> None:
        snapshot = {
            "received_at": "2026-11-22T10:00:00+08:00",
            "timestamp": 123456,
            "days": ["2026-11-22"],
            "start": 0,
            "count": 30,
            "total": 1,
            "quota_type": 2,
            "sort_type": 1,
            "limit_type": 0,
            "index_names": ["涨幅", "成交额"],
            "indexes": [],
            "items": [{
                "stock_id": "301313",
                "stock_name": "凡拓数创",
                "status": 0,
                "quotas": ["20.00%", "17.25"] + [""] * 32 + ["1.07", "2105万", "-2.11%"],
                "kzz_quotas": [],
                "featured_quotas": [],
                "bid_quotas": {"vol_ratio": 1.07, "turnover": 210500000, "inc_rate": -2.11},
                "bid_quotas_raw_hex": "abcd",
            }],
        }
        delta = {
            **snapshot,
            "received_at": "2026-11-22T10:00:01+08:00",
            "timestamp": 123457,
            "indexes": [2],
            "items": [{
                "stock_id": "000001",
                "stock_name": "平安银行",
                "quotas": ["1.2%", "11.00"],
                "kzz_quotas": [],
                "featured_quotas": [],
                "bid_quotas": {},
                "bid_quotas_raw_hex": "",
            }],
        }
        metadata = {
            "captured_at": "2026-11-22T10:00:00+08:00",
            "snapshot_count": 2,
            "row_count": 2,
            "start": 0,
            "requested_count": 30,
            "server_total": 1,
            "request_params": {"count": 30},
            "raw_file": "raw.frames",
            "duration_seconds": 0,
            "source": "APK guest Socket command 3004",
        }

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = SimpleNamespace(
                quota_type=0, sort_type=1, limit_type=0, start=0, count=30,
                cx_type=0, st_type=0, zb_type=0, cyb_type=0, kcb_type=0,
                bjs_type=1, index_type="", duration=0, timeout=10,
                no_snapshot=True,
            )
            def fake_fetch(**kwargs):
                kwargs["on_snapshot"](snapshot)
                kwargs["on_snapshot"](delta)
                return [], metadata

            with patch("kaipanla_plate.sync.fetch_realtime_stock_quotes", side_effect=fake_fetch):
                result = _sync_realtime_stocks(
                    args=args,
                    analysis_dir=None,
                    output_dir=root / "latest",
                    raw_dir=root / "raw",
                    snapshots_dir=root / "snapshots",
                    now=datetime(2026, 11, 22, tzinfo=timezone.utc),
                    generated_at="2026-11-22T00:00:00+00:00",
                )

            self.assertEqual(result, 0)
            csv_path = root / "latest" / "realtime_stock_quotes.csv"
            with csv_path.open(encoding="utf-8-sig", newline="") as stream:
                import csv

                reader = csv.DictReader(stream)
                self.assertEqual(tuple(reader.fieldnames or ()), REALTIME_STOCK_COLUMNS)
                rows = list(reader)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["个股代码"], "301313")
            self.assertEqual(rows[0]["列表行索引"], "0")
            self.assertEqual(rows[0]["更新类型"], "全量")
            self.assertEqual(rows[0]["最新价原始值"], "17.25")
            self.assertEqual(rows[0]["竞价量比原始值"], "1.07")
            self.assertEqual(rows[0]["竞价金额原始值"], "2105万")
            self.assertEqual(rows[0]["竞价涨幅原始值"], "-2.11%")
            self.assertEqual(json.loads(rows[0]["表头名称列表_JSON"]), ["涨幅", "成交额"])
            self.assertEqual(json.loads(rows[0]["增量行索引列表_JSON"]), [])
            latest_path = root / "latest" / "realtime_stock_quotes_latest.csv"
            with latest_path.open(encoding="utf-8-sig", newline="") as stream:
                latest_rows = list(csv.DictReader(stream))
            self.assertEqual([row["列表行索引"] for row in latest_rows], ["0", "2"])
            self.assertEqual(latest_rows[1]["个股代码"], "000001")
            with csv_path.open(encoding="utf-8-sig", newline="") as stream:
                event_rows = list(csv.DictReader(stream))
            self.assertEqual([row["更新类型"] for row in event_rows], ["全量", "增量"])
            self.assertEqual(event_rows[1]["列表行索引"], "2")
            manifest = json.loads((root / "latest" / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["schema_version"], SCHEMA_VERSION)
            self.assertEqual(manifest["datasets"]["realtime_stocks"]["rows"], 2)
            self.assertEqual(manifest["datasets"]["realtime_stocks"]["live_state_rows"], 2)
            self.assertEqual(manifest["datasets"]["realtime_stocks"]["connection_generations"], [])
            self.assertEqual(manifest["datasets"]["realtime_stocks"]["reconnect_count"], 0)
            self.assertEqual(manifest["datasets"]["realtime_stocks"]["diagnostics_file"], "")


class RealtimeCaptureTests(unittest.TestCase):
    def test_fetch_delivers_pushes_while_socket_driver_is_running(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            analysis = root / "analysis"
            native = analysis / "native"
            native.mkdir(parents=True)
            marker = root / "parent_received_first.json"
            driver = native / "kaipanla_guest_challenge.py"
            driver.write_text(
                "import argparse, json, time\n"
                "from pathlib import Path\n"
                "parser = argparse.ArgumentParser()\n"
                "parser.add_argument('--output', type=Path, required=True)\n"
                "parser.add_argument('--raw-output', type=Path)\n"
                "args, _ = parser.parse_known_args()\n"
                "args.output.parent.mkdir(parents=True, exist_ok=True)\n"
                "with args.output.open('w', encoding='utf-8') as stream:\n"
                "    stream.write(json.dumps({'items': [{'stock_id': '000001'}], 'timestamp': 1}) + '\\n')\n"
                "    stream.flush()\n"
                f"    deadline = time.monotonic() + 3; marker = Path({str(marker)!r})\n"
                "    while not marker.exists() and time.monotonic() < deadline: time.sleep(0.02)\n"
                "    if not marker.exists(): raise SystemExit('parent did not consume first push before exit')\n"
                "    stream.write(json.dumps({'items': [{'stock_id': '000002'}], 'timestamp': 2}) + '\\n')\n"
                "    stream.flush()\n"
                "if args.raw_output:\n"
                "    args.raw_output.write_bytes(b'raw-frame')\n",
                encoding="utf-8",
            )
            received: list[dict] = []

            def on_snapshot(snapshot: dict) -> None:
                received.append(snapshot)
                if len(received) == 1:
                    marker.write_text("received", encoding="utf-8")

            snapshots, metadata = fetch_realtime_stock_quotes(
                analysis_dir=analysis,
                raw_dir=root / "raw",
                count=30,
                duration=1,
                timeout=2,
                on_snapshot=on_snapshot,
                collect_snapshots=False,
            )

            self.assertEqual(snapshots, [])
            self.assertEqual([item["timestamp"] for item in received], [1, 2])
            self.assertEqual(metadata["snapshot_count"], 2)
            self.assertEqual(metadata["row_count"], 2)
            self.assertEqual(Path(metadata["raw_file"]).read_bytes(), b"raw-frame")


if __name__ == "__main__":
    unittest.main()
