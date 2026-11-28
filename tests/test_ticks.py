from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from kaipanla_plate.ticks import (
    download_historical_stock_ticks,
    fetch_historical_stock_ticks,
    fetch_stock_tick_page,
    normalize_stock_tick_payload,
)


def _tick(time_value: str, *, amount: int = 100) -> list[Any]:
    return [time_value, "10.25", 1, "20", {"v": 4}, 0, [6], amount]


class FakeTickClient:
    def __init__(self) -> None:
        self.request_count = 0
        self.pacer = type("Pacer", (), {"interval": 1.25})()
        self.historical_calls: list[tuple[str, str]] = []
        self.page_calls: list[dict[str, Any]] = []
        self.payload = {
            "errcode": 0,
            "Day": "2026-11-27",
            "Count": 3,
            "fb": [
                _tick("09:14:59", amount=1),
                _tick("09:15:00", amount=2),
                _tick("09:44:59", amount=3),
                _tick("09:45:00", amount=4),
                ["bad-row"],
            ],
        }

    def fetch_historical_stock_tick_payload(self, stock_id: str, day: str) -> dict[str, Any]:
        self.request_count += 1
        self.historical_calls.append((stock_id, day))
        return self.payload

    def fetch_stock_tick_page_payload(self, stock_id: str, **params: Any) -> dict[str, Any]:
        self.request_count += 1
        self.page_calls.append({"stock_id": stock_id, **params})
        return self.payload


class StockTickFunctionTests(unittest.TestCase):
    def test_historical_fetch_normalizes_date_and_applies_half_open_range(self) -> None:
        client = FakeTickClient()
        result = fetch_historical_stock_ticks(
            client, "600000", "2026-11-27", start_time="09:15", end_time="09:45"
        )
        self.assertEqual(client.historical_calls, [("600000", "20261127")])
        self.assertEqual(result["total_count"], 3)
        self.assertEqual(result["received_count"], 5)
        self.assertEqual(result["invalid_row_count"], 1)
        self.assertEqual(result["filtered_count"], 2)
        self.assertEqual([row["时间"] for row in result["items"]], ["09:15:00", "09:44:59"])

    def test_current_tick_page_passes_apk_page_parameters(self) -> None:
        client = FakeTickClient()
        result = fetch_stock_tick_page(client, "600000", index=25, count=10, tick_type=2)
        self.assertEqual(client.page_calls, [{"stock_id": "600000", "index": 25, "count": 10, "tick_type": 2}])
        self.assertEqual(result["day"], "20261127")
        self.assertEqual(result["received_count"], 5)

    def test_normalizer_keeps_raw_fields_and_supports_time_only_payload(self) -> None:
        result = normalize_stock_tick_payload(
            {"fb": [_tick("09:20", amount=987)]}, "000001", day="20261127"
        )
        self.assertEqual(result["items"][0]["个股代码"], "000001")
        self.assertEqual(result["items"][0]["交易日"], "20261127")
        self.assertEqual(result["items"][0]["成交金额原始值"], 987)
        self.assertEqual(result["items"][0]["原始字段4_JSON"], '{"v":4}')

    def test_download_writes_filtered_csv_full_raw_payload_and_manifest(self) -> None:
        client = FakeTickClient()
        with tempfile.TemporaryDirectory() as directory:
            manifest = download_historical_stock_ticks(
                client,
                "600000",
                "20261127",
                directory,
                start_time="09:15",
                end_time="09:45",
            )
            csv_path = Path(directory) / manifest["files"]["csv"]
            raw_path = Path(directory) / manifest["files"]["raw_json"]
            saved_manifest = json.loads((Path(directory) / "manifest.json").read_text(encoding="utf-8"))
            with csv_path.open(encoding="utf-8-sig", newline="") as stream:
                rows = list(csv.DictReader(stream))
            raw_payload = json.loads(raw_path.read_text(encoding="utf-8"))

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["时间"], "09:15:00")
        self.assertEqual(len(raw_payload["fb"]), 5)
        self.assertEqual(manifest["counts"]["server_count"], 3)
        self.assertEqual(manifest["counts"]["exported_rows"], 2)
        self.assertEqual(manifest["request_count"], 1)
        self.assertEqual(saved_manifest["request"]["end_time_exclusive"], "09:45:00")

    def test_range_validation_requires_a_valid_pair(self) -> None:
        client = FakeTickClient()
        with self.assertRaisesRegex(ValueError, "supplied together"):
            fetch_historical_stock_ticks(client, "600000", "20261127", start_time="09:15")
        with self.assertRaisesRegex(ValueError, "earlier"):
            normalize_stock_tick_payload(
                {"fb": []}, "600000", start_time="09:45", end_time="09:15"
            )


if __name__ == "__main__":
    unittest.main()
