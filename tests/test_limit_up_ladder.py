from __future__ import annotations

import csv
import json
import struct
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from kaipanla_plate._challenge.native.kaipanla_guest_challenge import (
    encode_limit_up_ladder_request,
    parse_limit_up_ladder_response,
    parse_proto,
    pb_int,
    pb_string,
    varint,
)
from kaipanla_plate.core.contracts import SubscriptionSpec
from kaipanla_plate.limit_up_watch import load_ladder_config, run_limit_up_watch


def pb_bytes(field: int, value: bytes) -> bytes:
    return varint((field << 3) | 2) + varint(len(value)) + value


def pb_float(field: int, value: float) -> bytes:
    return varint((field << 3) | 5) + struct.pack("<f", value)


def stock(code: str, name: str, increase: float = 10.0) -> dict:
    return {
        "stock_id": code,
        "stock_name": name,
        "price_raw": 123400,
        "price": 12.34,
        "increase": increase,
        "zt_time": 1795140054,
        "zt_reason": "测试概念",
        "zt_reason_count": 2,
        "state": 1,
        "zt_state": "封板",
        "main_net_amount": -12345,
        "main_buy": 20000,
        "main_sell": 32345,
        "total_turnover": 500000,
        "plate": "测试概念",
    }


class LimitUpProtocolTests(unittest.TestCase):
    def test_request_encodes_pid_order_and_direction(self) -> None:
        fields = parse_proto(encode_limit_up_ladder_request(4, 9, 1))
        self.assertEqual(fields, [(1, 0, 4), (2, 0, 9), (3, 0, 1)])
        with self.assertRaises(ValueError):
            encode_limit_up_ladder_request(6)

    def test_response_parses_items_signed_amounts_and_packed_delta_indexes(self) -> None:
        item = b"".join((
            pb_string(1, "600001"), pb_string(2, "测试股"), pb_int(3, 1),
            pb_int(4, 2), pb_int(5, 123400), pb_float(6, 9.98), pb_int(7, 1795140054),
            pb_string(8, "概念"), pb_int(9, 3), pb_string(10, "jump"),
            pb_string(11, "触板"), pb_int(12, 500), pb_int(13, 800),
            pb_int(14, -12345), pb_int(15, 1000), pb_int(16, 13345),
            pb_int(17, 9999), pb_string(18, "概念A"), pb_float(19, 12.5),
            pb_int(20, 100000), pb_float(21, 4.2),
        ))
        packed_indexes = varint(2) + varint(5)
        response = b"".join((
            pb_int(1, 4), pb_int(2, 9), pb_string(4, "2026-11-20"),
            pb_int(5, 10), pb_bytes(10, item), pb_bytes(11, packed_indexes),
        ))
        parsed = parse_limit_up_ladder_response(response)
        self.assertEqual(parsed["pid_type"], 4)
        self.assertEqual(parsed["order_type"], 9)
        self.assertEqual(parsed["day"], "2026-11-20")
        self.assertEqual(parsed["total"], 10)
        self.assertEqual(parsed["indexes"], [2, 5])
        row = parsed["items"][0]
        self.assertEqual(row["stock_id"], "600001")
        self.assertAlmostEqual(row["price"], 12.34, places=4)
        self.assertAlmostEqual(row["increase"], 9.98, places=2)
        self.assertEqual(row["main_net_amount"], -12345)
        self.assertEqual(row["zt_reason_count"], 3)
        self.assertEqual(row["zt_state"], "触板")


class LimitUpWatchTests(unittest.TestCase):
    def test_default_config_pairs_limit_up_and_broken_board_groups(self) -> None:
        config = load_ladder_config()
        self.assertEqual(
            [(view["command_id"], view["pid_type"]) for view in config["views"]],
            [(command_id, pid_type) for pid_type in range(1, 6) for command_id in (2120, 2121)],
        )
        self.assertEqual(config["views"][0]["name"], "今日首板涨停")
        self.assertEqual(config["views"][1]["name"], "今日首板破板")

    def test_subscription_spec_accepts_broken_board_command(self) -> None:
        spec = SubscriptionSpec(
            "limit_up_ladder", {"command_id": 2121, "pid_type": 2}, "今日二板破板",
        )
        self.assertEqual(spec.params["command_id"], 2121)
        self.assertEqual(spec.params["pid_type"], 2)
        with self.assertRaises(ValueError):
            SubscriptionSpec("limit_up_ladder", {"command_id": 2122, "pid_type": 2})

    def test_watch_merges_views_and_records_rank_entry_exit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "ladder.json"
            config_path.write_text(json.dumps({
                "version": 1,
                "startup_stagger_seconds": 0.05,
                "views": [
                    {"command_id": 2120, "pid_type": 3, "name": "今日三板涨停", "order_type": 4, "sort_type": 0},
                    {"command_id": 2121, "pid_type": 3, "name": "今日三板破板", "order_type": 4, "sort_type": 0},
                    {"command_id": 2120, "pid_type": 4, "name": "今日四板涨停", "order_type": 4, "sort_type": 0},
                ],
            }, ensure_ascii=False), encoding="utf-8")
            full_a = {
                "received_at": "2026-11-23T09:30:00+08:00", "day": "2026-11-23",
                "command": 2120, "pid_type": 3, "order_type": 4, "sort_type": 0, "total": 100,
                "indexes": [], "items": [stock("000001", "甲"), stock("000002", "乙")],
            }
            delta_a = {
                "received_at": "2026-11-23T09:30:01+08:00", "day": "2026-11-23",
                "command": 2120, "pid_type": 3, "order_type": 4, "sort_type": 0, "total": 100,
                "indexes": [1], "items": [stock("000003", "丙", 2.0)],
            }
            full_b = {
                "received_at": "2026-11-23T09:30:02+08:00", "day": "2026-11-23",
                "command": 2120, "pid_type": 4, "order_type": 4, "sort_type": 0, "total": 100,
                "indexes": [], "items": [stock("000001", "甲"), stock("000003", "丙")],
            }
            broken_a = {
                "received_at": "2026-11-23T09:30:03+08:00", "day": "2026-11-23",
                "command": 2121, "pid_type": 3, "order_type": 4, "sort_type": 0, "total": 100,
                "indexes": [], "items": [stock("000001", "甲"), stock("000004", "丁", -1.0)],
            }

            def fake_fetch(**kwargs):
                if kwargs["command_id"] == 2121:
                    kwargs["on_snapshot"](broken_a)
                    count = 1
                elif kwargs["pid_type"] == 3:
                    kwargs["on_snapshot"](full_a)
                    kwargs["on_snapshot"](delta_a)
                    count = 2
                else:
                    kwargs["on_snapshot"](full_b)
                    count = 1
                return [], {
                    "snapshot_count": count,
                    "row_count": 3 if count == 2 else 2,
                    "captured_at": "2026-11-23T09:30:02+08:00",
                    "server_total": 100,
                    "data_day": "2026-11-23",
                    "request_params": {"command_id": kwargs["command_id"], "pid_type": kwargs["pid_type"]},
                    "raw_file": "",
                    "duration_seconds": 0,
                }

            args = SimpleNamespace(
                ladder_config=config_path, duration=0, timeout=5, no_snapshot=True,
            )
            with patch("kaipanla_plate.limit_up_watch.fetch_limit_up_ladder", side_effect=fake_fetch):
                result = run_limit_up_watch(
                    args=args, analysis_dir=None, output_dir=root / "latest",
                    raw_dir=root / "raw", snapshots_dir=root / "snapshots",
                    now=datetime(2026, 11, 23, tzinfo=timezone.utc),
                    generated_at="2026-11-23T00:00:00+00:00",
                )
            self.assertEqual(result, 0)

            with (root / "latest" / "limit_up_ladder_current.csv").open(encoding="utf-8-sig", newline="") as stream:
                current = list(csv.DictReader(stream))
            self.assertEqual([row["个股代码"] for row in current], ["000001", "000003", "000004"])
            self.assertEqual(json.loads(current[0]["当前梯队PidType列表_JSON"]), [3, 4])
            self.assertEqual(
                json.loads(current[0]["当前梯队榜单列表_JSON"]),
                [{"command_id": 2120, "pid_type": 3},
                 {"command_id": 2121, "pid_type": 3},
                 {"command_id": 2120, "pid_type": 4}],
            )
            self.assertEqual(len(json.loads(current[0]["梯队成员关系_JSON"])), 3)

            with (root / "latest" / "limit_up_ladder_seen.csv").open(encoding="utf-8-sig", newline="") as stream:
                seen = {row["个股代码"]: row for row in csv.DictReader(stream)}
            self.assertEqual(set(seen), {"000001", "000002", "000003", "000004"})
            self.assertEqual(json.loads(seen["000002"]["当前梯队PidType列表_JSON"]), [])

            with (root / "latest" / "limit_up_ladder_events.csv").open(encoding="utf-8-sig", newline="") as stream:
                events = list(csv.DictReader(stream))
            exits = [row for row in events if row["事件类型"] == "梯队成员退出"]
            self.assertEqual(
                [(row["CommandID"], row["PidType"], row["个股代码"]) for row in exits],
                [("2120", "3", "000002")],
            )
            self.assertEqual(exits[0]["上一名次"], "2")
            self.assertEqual(exits[0]["当前名次"], "")
            manifest = json.loads((root / "latest" / "manifest.json").read_text(encoding="utf-8"))
            dataset = manifest["datasets"]["limit_up_ladder"]
            self.assertEqual(dataset["unique_current_stocks"], 3)
            self.assertEqual(dataset["unique_seen_stocks"], 4)
            self.assertEqual(dataset["status"], "complete")


if __name__ == "__main__":
    unittest.main()
