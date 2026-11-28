from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any

from kaipanla_plate.historical_stock_list import (
    download_historical_stock_list,
    fetch_historical_stock_list_page,
)


def _raw_row(code: str, *, turnover: int, main_net: int) -> list[Any]:
    row: list[Any] = [0] * 70
    row[0] = code
    row[1] = f"stock-{code}"
    row[4] = "测试板块"
    row[6] = "1.25"
    row[7] = turnover
    row[11] = 250
    row[12] = -100
    row[13] = main_net
    row[55] = 80
    return row


class FakeHistoryClient:
    def __init__(self, rows: list[list[Any]]) -> None:
        self.rows = rows
        self.calls: list[dict[str, Any]] = []
        self.request_count = 0
        self.pacer = type("Pacer", (), {"interval": 1.5})()

    def fetch_historical_stock_ranking_page(self, **params: Any) -> dict[str, Any]:
        self.calls.append(params)
        self.request_count += 1
        start = params["index"]
        end = start + params["page_size"]
        return {
            "errcode": 0,
            "Count": len(self.rows),
            "list": self.rows[start:end],
        }


class HistoricalStockListTests(unittest.TestCase):
    def test_page_normalizes_interval_and_auction_aliases(self) -> None:
        client = FakeHistoryClient([_raw_row("000001", turnover=1234, main_net=-45)])

        result = fetch_historical_stock_list_page(
            client, day="2026-11-27", start_time="09:25:00", end_time="09:30",
            sort_by="main-net", index=0, page_size=10,
        )

        self.assertEqual(client.calls[0]["day"], "20261127")
        self.assertEqual(client.calls[0]["start_time"], "0925")
        self.assertEqual(client.calls[0]["end_time"], "0930")
        self.assertEqual(client.calls[0]["quota_type"], 1)
        self.assertEqual(result["rows"][0]["区间成交额原始值"], "1234")
        self.assertEqual(result["rows"][0]["竞价金额原始值"], "1234")
        self.assertEqual(result["rows"][0]["区间主力净额原始值"], "-45")
        self.assertEqual(result["rows"][0]["竞价净额原始值"], "-45")
        self.assertNotIn("raw", result)

    def test_other_intervals_do_not_claim_auction_fields(self) -> None:
        client = FakeHistoryClient([_raw_row("000001", turnover=1234, main_net=-45)])
        result = fetch_historical_stock_list_page(
            client, day="20261127", start_time="09:30", end_time="09:32",
        )
        self.assertEqual(result["rows"][0]["竞价金额原始值"], "")
        self.assertEqual(result["rows"][0]["竞价净额原始值"], "")

    def test_download_paginates_and_writes_csv(self) -> None:
        client = FakeHistoryClient([
            _raw_row("000001", turnover=100, main_net=20),
            _raw_row("000002", turnover=200, main_net=30),
            _raw_row("600000", turnover=300, main_net=40),
        ])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "history.csv"
            result = download_historical_stock_list(
                client=client,
                day="20261127",
                start_time="0925",
                end_time="0930",
                page_size=2,
                output_path=output,
            )
            with output.open(encoding="utf-8-sig", newline="") as stream:
                csv_rows = list(csv.DictReader(stream))
            manifest_path = output.with_suffix(".manifest.json")
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

        self.assertEqual(len(client.calls), 2)
        self.assertEqual([call["index"] for call in client.calls], [0, 2])
        self.assertEqual(result["服务端总数"], 3)
        self.assertEqual(result["下载数量"], 3)
        self.assertEqual(result["页数"], 2)
        self.assertTrue(result["是否完整"])
        self.assertEqual([row["名次"] for row in result["rows"]], ["1", "2", "3"])
        self.assertEqual(csv_rows[2]["竞价金额原始值"], "300")
        self.assertEqual(csv_rows[2]["竞价净额原始值"], "40")
        self.assertEqual(manifest["rows"], 3)
        self.assertEqual(manifest["intraday_interval"], {"start": "0925", "end": "0930"})
        self.assertEqual(result["清单文件"], str(manifest_path.resolve()))

    def test_rejects_invalid_range_and_unverified_sort(self) -> None:
        client = FakeHistoryClient([])
        with self.assertRaisesRegex(ValueError, "later than"):
            fetch_historical_stock_list_page(
                client, day="20261127", start_time="0930", end_time="0925",
            )
        with self.assertRaisesRegex(ValueError, "Unsupported sort_by"):
            fetch_historical_stock_list_page(
                client, day="20261127", start_time="0925", end_time="0930",
                sort_by="auction-amount",
            )


if __name__ == "__main__":
    unittest.main()
