from __future__ import annotations

import csv
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from kaipanla_plate._challenge.native.kaipanla_guest_challenge import (
    encode_da_ban_stock_list_request,
    parse_da_ban_stock_list_response,
    parse_proto,
    pb_int,
    pb_string,
    varint,
)
from kaipanla_plate.auction_watch import run_auction_watch
from kaipanla_plate.challenge import fetch_auction_bidding
from kaipanla_plate.cli import build_parser


def pb_bytes(field: int, value: bytes) -> bytes:
    return varint((field << 3) | 2) + varint(len(value)) + value


def auction_item(code: str, name: str, bid_amount: str) -> dict:
    quotas = [bid_amount, "3.21", "4500000", "1.25", "12000000"]
    return {
        "stock_id": code,
        "stock_name": name,
        "stock_tag": "竞价测试",
        "financing_tag": 1,
        "back_zt": 0,
        "warn_tag": "",
        "quotas_raw": quotas,
        "limit_bid_amount_raw": quotas[0],
        "auction_change_raw": quotas[1],
        "auction_net_amount_raw": quotas[2],
        "auction_turnover_rate_raw": quotas[3],
        "auction_turnover_raw": quotas[4],
    }


class AuctionProtocolTests(unittest.TestCase):
    def test_request_uses_apk_pid_metric_direction_page_and_filters(self) -> None:
        body = encode_da_ban_stock_list_request(
            order_type=18, sort_type=1, index=30, count=50, cx_type=1,
        )
        self.assertEqual(parse_proto(body), [
            (1, 0, 8), (2, 0, 18), (3, 0, 1), (4, 0, 30),
            (5, 0, 50), (6, 0, 1),
        ])
        with self.assertRaises(ValueError):
            encode_da_ban_stock_list_request(pid_type=1)
        with self.assertRaises(ValueError):
            encode_da_ban_stock_list_request(sort_type=2)

    def test_response_parses_order_metadata_quotas_and_delta_indexes(self) -> None:
        item = b"".join((
            pb_string(1, "000001"), pb_string(2, "平安银行"),
            pb_string(3, "测试标签"), pb_int(4, 1), pb_int(5, 0),
            pb_string(6, ""), pb_string(100, "1234567"),
            pb_string(100, "2.35"), pb_string(100, "300000"),
            pb_string(100, "0.72"), pb_string(100, "920000"),
        ))
        response = b"".join((
            pb_int(1, 8), pb_int(2, 18), pb_int(3, 1),
            pb_int(4, 0), pb_int(5, 30), pb_bytes(20, item),
            pb_bytes(21, varint(0) + varint(1)), pb_int(22, 176),
            pb_string(23, "2026-11-23"),
        ))

        parsed = parse_da_ban_stock_list_response(response)
        self.assertEqual(parsed["pid_type"], 8)
        self.assertEqual(parsed["order_type"], 18)
        self.assertEqual(parsed["sort_type"], 1)
        self.assertEqual(parsed["max_size"], 176)
        self.assertEqual(parsed["date"], "2026-11-23")
        self.assertEqual(parsed["indexes"], [0, 1])
        row = parsed["items"][0]
        self.assertEqual(row["stock_id"], "000001")
        self.assertEqual(row["limit_bid_amount_raw"], "1234567")
        self.assertEqual(row["auction_turnover_raw"], "920000")
        self.assertEqual(row["quotas_raw"][:2], ["1234567", "2.35"])


class AuctionWatchTests(unittest.TestCase):
    def test_cli_exposes_auction_watch_with_apk_metric_default(self) -> None:
        args = build_parser().parse_args(["auction-watch"])
        self.assertEqual(args.dataset, "auction-watch")
        self.assertEqual(args.auction_order_type, 18)
        self.assertEqual(args.sort_type, 1)
        self.assertEqual(args.count, 30)

    def test_watch_applies_indexed_updates_and_writes_stable_csvs(self) -> None:
        full = {
            "received_at": "2026-11-23T09:20:00+08:00", "date": "2026-11-23",
            "pid_type": 8, "order_type": 18, "sort_type": 1, "index": 0,
            "count": 30, "max_size": 176, "indexes": [],
            "items": [auction_item("000001", "甲股", "1000"), auction_item("000002", "乙股", "900")],
        }
        delta = {
            "received_at": "2026-11-23T09:20:01+08:00", "date": "2026-11-23",
            "pid_type": 8, "order_type": 18, "sort_type": 1, "index": 0,
            "count": 30, "max_size": 176, "indexes": [0, 1],
            "items": [auction_item("000001", "甲股", "1200"), auction_item("000003", "丙股", "950")],
        }

        def fake_fetch(**kwargs):
            kwargs["on_snapshot"](full)
            kwargs["on_snapshot"](delta)
            return [], {
                "snapshot_count": 2,
                "row_count": 4,
                "captured_at": "2026-11-23T09:20:01+08:00",
                "request_params": {"pid_type": 8, "order_type": 18, "sort_type": 1},
                "server_total": 176,
                "data_day": "2026-11-23",
                "raw_file": "",
                "duration_seconds": 0,
            }

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = SimpleNamespace(
                auction_order_type=18, sort_type=1, start=0, count=30,
                cx_type=0, st_type=0, zb_type=0, cyb_type=0, kcb_type=0,
                duration=0, timeout=5, no_snapshot=True,
            )
            with patch("kaipanla_plate.auction_watch.fetch_auction_bidding", side_effect=fake_fetch):
                result = run_auction_watch(
                    args=args,
                    analysis_dir=None,
                    output_dir=root / "latest",
                    raw_dir=root / "raw",
                    snapshots_dir=root / "snapshots",
                    now=datetime(2026, 11, 23, tzinfo=timezone.utc),
                    generated_at="2026-11-23T00:00:00+00:00",
                )

            self.assertEqual(result, 0)
            with (root / "latest" / "auction_bidding_current.csv").open(
                encoding="utf-8-sig", newline="",
            ) as stream:
                current = list(csv.DictReader(stream))
            self.assertEqual([row["个股代码"] for row in current], ["000001", "000003"])
            self.assertEqual(current[0]["涨停委买额原始值"], "1200")
            self.assertEqual(current[0]["名次"], "1")

            with (root / "latest" / "auction_bidding_seen.csv").open(
                encoding="utf-8-sig", newline="",
            ) as stream:
                seen = {row["个股代码"]: row for row in csv.DictReader(stream)}
            self.assertEqual(set(seen), {"000001", "000002", "000003"})
            self.assertEqual(seen["000002"]["当前名次"], "")

            with (root / "latest" / "auction_bidding_events.csv").open(
                encoding="utf-8-sig", newline="",
            ) as stream:
                events = list(csv.DictReader(stream))
            exits = [row for row in events if row["事件类型"] == "榜单成员退出"]
            self.assertEqual([(row["个股代码"], row["上一名次"]) for row in exits], [("000002", "2")])
            self.assertEqual(events[-1]["排序指标代码"], "18")

            manifest = json.loads((root / "latest" / "manifest.json").read_text(encoding="utf-8"))
            dataset = manifest["datasets"]["auction_bidding"]
            self.assertEqual(dataset["status"], "complete")
            self.assertEqual(dataset["unique_current_stocks"], 2)
            self.assertEqual(dataset["unique_seen_stocks"], 3)

    def test_capture_wrapper_copies_raw_frames_before_temp_cleanup(self) -> None:
        snapshot = {
            "pid_type": 8,
            "order_type": 18,
            "sort_type": 1,
            "index": 0,
            "count": 1,
            "max_size": 1,
            "date": "2026-11-23",
            "indexes": [],
            "items": [auction_item("000001", "甲股", "1000")],
            "received_at": "2026-11-23T09:20:00+08:00",
        }

        class FakeProcess:
            returncode = 0

            def __init__(self, command, **_kwargs):
                output_path = Path(command[command.index("--output") + 1])
                raw_path = Path(command[command.index("--raw-output") + 1])
                output_path.write_text(json.dumps(snapshot) + "\n", encoding="utf-8")
                raw_path.write_bytes(b"raw-frame")

            def poll(self):
                return 0

        with tempfile.TemporaryDirectory() as directory:
            with patch("kaipanla_plate.challenge.subprocess.Popen", FakeProcess):
                snapshots, metadata = fetch_auction_bidding(
                    analysis_dir=None,
                    raw_dir=Path(directory),
                    duration=0,
                    count=1,
                )
            self.assertEqual(len(snapshots), 1)
            self.assertEqual(snapshots[0]["items"][0]["stock_id"], "000001")
            raw_path = Path(metadata["raw_file"])
            self.assertTrue(raw_path.is_file())
            self.assertEqual(raw_path.read_bytes(), b"raw-frame")


if __name__ == "__main__":
    unittest.main()
