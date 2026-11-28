from __future__ import annotations

import csv
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from kaipanla_plate.realtime_watch import load_watch_config, run_realtime_watch


def stock(code: str, name: str, metric: str) -> dict:
    quotas = [""] * 56
    quotas[1] = "12.34"
    quotas[7] = metric
    quotas[13] = metric
    quotas[35] = metric
    quotas[55] = metric
    return {"stock_id": code, "stock_name": name, "quotas": quotas, "bid_quotas": {}}


class RealtimeWatchConfigTests(unittest.TestCase):
    def test_packaged_config_uses_four_views_and_350_slots(self) -> None:
        config = load_watch_config()
        self.assertEqual(sum(view["count"] for view in config["views"]), 350)
        self.assertEqual([view["quota_type"] for view in config["views"]], [23, 1, 41, 8])
        self.assertEqual(config["unique_stock_target"], 500)
        self.assertEqual(config["startup_stagger_seconds"], 1.5)


class RealtimeWatchCaptureTests(unittest.TestCase):
    def test_overlapping_views_deduplicate_and_track_entries_exits(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config_path = root / "views.json"
            config_path.write_text(json.dumps({
                "version": 1,
                "unique_stock_target": 2,
                "startup_stagger_seconds": 0.05,
                "views": [
                    {"id": "view_a", "name": "榜单A", "quota_type": 1, "metric_name": "净额",
                     "array_position": 13, "sort_type": 1, "start": 0, "count": 2},
                    {"id": "view_b", "name": "榜单B", "quota_type": 8, "metric_name": "成交额",
                     "array_position": 7, "sort_type": 1, "start": 0, "count": 2},
                ],
            }, ensure_ascii=False), encoding="utf-8")
            full_a = {
                "received_at": "2026-11-20T10:00:00+08:00", "timestamp": 1,
                "start": 0, "count": 2, "total": 100, "indexes": [],
                "items": [stock("000001", "甲", "10"), stock("000002", "乙", "9")],
            }
            delta_a = {
                "received_at": "2026-11-20T10:00:01+08:00", "timestamp": 2,
                "start": 0, "count": 2, "total": 100, "indexes": [1],
                "items": [stock("000003", "丙", "8")],
            }
            full_b = {
                "received_at": "2026-11-20T10:00:02+08:00", "timestamp": 3,
                "start": 0, "count": 2, "total": 100, "indexes": [],
                "items": [stock("000001", "甲", "10"), stock("000003", "丙", "8")],
            }

            def fake_fetch(**kwargs):
                if kwargs["quota_type"] == 1:
                    kwargs["on_snapshot"](full_a)
                    kwargs["on_snapshot"](delta_a)
                else:
                    kwargs["on_snapshot"](full_b)
                return [], {
                    "snapshot_count": 2 if kwargs["quota_type"] == 1 else 1,
                    "row_count": 3 if kwargs["quota_type"] == 1 else 2,
                    "captured_at": "2026-11-20T10:00:02+08:00",
                    "server_total": 100,
                    "request_params": {"quota_type": kwargs["quota_type"]},
                    "raw_file": "",
                    "duration_seconds": 0,
                    "source": "APK command 3004",
                    "start": 0,
                    "requested_count": 2,
                }

            args = SimpleNamespace(
                watch_config=config_path, duration=0, timeout=5, no_snapshot=True,
                snapshots_dir=root / "snapshots", workspace_root=root,
            )
            with patch("kaipanla_plate.realtime_watch.fetch_realtime_stock_quotes", side_effect=fake_fetch):
                result = run_realtime_watch(
                    args=args, analysis_dir=None, output_dir=root / "latest",
                    raw_dir=root / "raw", snapshots_dir=root / "snapshots",
                    now=datetime(2026, 11, 20, tzinfo=timezone.utc),
                    generated_at="2026-11-20T00:00:00+00:00",
                )

            self.assertEqual(result, 0)
            with (root / "latest" / "realtime_watch_current.csv").open(encoding="utf-8-sig", newline="") as stream:
                current = list(csv.DictReader(stream))
            self.assertEqual([row["个股代码"] for row in current], ["000001", "000003"])
            memberships = json.loads(current[0]["榜单成员关系_JSON"])
            self.assertEqual({row["view_id"] for row in memberships}, {"view_a", "view_b"})
            self.assertEqual(memberships[0]["raw_item"]["stock_id"], "000001")
            self.assertEqual(
                {row["个股代码"]: json.loads(row["当前榜单ID列表_JSON"]) for row in current},
                {"000001": ["view_a", "view_b"], "000003": ["view_a", "view_b"]},
            )

            with (root / "latest" / "realtime_watch_seen.csv").open(encoding="utf-8-sig", newline="") as stream:
                seen = {row["个股代码"]: row for row in csv.DictReader(stream)}
            self.assertEqual(set(seen), {"000001", "000002", "000003"})
            self.assertEqual(json.loads(seen["000002"]["当前榜单ID列表_JSON"]), [])
            self.assertEqual(json.loads(seen["000002"]["历史榜单ID列表_JSON"]), ["view_a"])
            self.assertEqual(seen["000002"]["超过唯一股票目标"], "是")

            with (root / "latest" / "realtime_watch_events.csv").open(encoding="utf-8-sig", newline="") as stream:
                events = list(csv.DictReader(stream))
            exits = [row for row in events if row["事件类型"] == "榜单成员退出"]
            self.assertEqual([(row["视图ID"], row["个股代码"]) for row in exits], [("view_a", "000002")])
            self.assertEqual(exits[0]["上一榜单名次"], "2")
            self.assertEqual(exits[0]["榜单名次"], "")
            entered = [row for row in events if row["个股代码"] == "000003" and row["视图ID"] == "view_a"]
            self.assertEqual(entered[-1]["榜单变化"], "新入榜")
            self.assertEqual(len([row for row in events if row["事件类型"] == "行情更新"]), 5)
            manifest = json.loads((root / "latest" / "manifest.json").read_text(encoding="utf-8"))
            dataset = manifest["datasets"]["realtime_watch"]
            self.assertEqual(dataset["unique_stocks_seen"], 3)
            self.assertTrue(dataset["target_exceeded"])
            self.assertEqual(dataset["status"], "complete")


if __name__ == "__main__":
    unittest.main()
