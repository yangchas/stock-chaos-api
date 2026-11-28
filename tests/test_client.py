from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path
from urllib.parse import parse_qs
from unittest.mock import patch

from kaipanla_plate.client import (
    APIResponseError,
    BOARD_LIST_URL,
    KaipanlaClient,
    MEMBERSHIP_URL,
)
from kaipanla_plate.sync import _fetch_memberships


class ClientHTTPTests(unittest.TestCase):
    def test_board_catalogue_stays_get_query(self) -> None:
        response = io.BytesIO(b'{"Plate":[{"s":"801001","n":"chip"}]}')
        client = KaipanlaClient(retries=0)
        with patch("kaipanla_plate.client.urlopen", return_value=response) as open_url:
            boards = client.fetch_boards()

        request = open_url.call_args.args[0]
        fields = parse_qs(request.full_url.split("?", 1)[1])
        self.assertEqual(request.method, "GET")
        self.assertIsNone(request.data)
        self.assertEqual(request.full_url.split("?", 1)[0], BOARD_LIST_URL)
        self.assertEqual(fields, {"c": ["Stock"], "a": ["GetSrarchStockMess"]})
        self.assertEqual(boards, [{"板块代码": "801001", "板块名称": "chip"}])

    def test_board_members_use_apk_post_form_and_common_fields(self) -> None:
        response = io.BytesIO(b'{"errcode":0,"Count":0,"Day":[],"list":[]}')
        client = KaipanlaClient(retries=0, device_id="fixture-device")
        with patch("kaipanla_plate.client.urlopen", return_value=response) as open_url:
            result = client.fetch_board_members({"板块代码": "801001", "板块名称": "芯片"})

        request = open_url.call_args.args[0]
        fields = parse_qs(request.data.decode("utf-8"), keep_blank_values=True)
        self.assertEqual(request.full_url, MEMBERSHIP_URL)
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.get_header("Content-type"), "application/x-www-form-urlencoded; charset=UTF-8")
        self.assertEqual(fields["c"], ["ZhiShuRanking"])
        self.assertEqual(fields["a"], ["ZhiShuStockList_W8"])
        self.assertEqual(fields["PlateID"], ["801001"])
        self.assertEqual(fields["DeviceID"], ["fixture-device"])
        self.assertEqual(fields["apiv"], ["w49"])
        self.assertEqual(fields["PhoneOSNew"], ["1"])
        self.assertEqual(fields["VerSion"], ["6.4.20.1"])
        self.assertEqual(fields["Red"], ["0"])
        self.assertNotIn("Filed_Type", fields)
        self.assertEqual(result["接口总数"], 0)

    def test_board_members_pages_and_normalizes_response(self) -> None:
        pages = [
            {"errcode": 0, "Count": 3, "Day": ["2026-11-27"], "list": [["000001", "平安银行"], ["600000", "浦发银行"]]},
            {"errcode": 0, "Count": 3, "Day": ["2026-11-27"], "list": [["600519", "贵州茅台"]]},
        ]
        responses = [io.BytesIO(json.dumps(page, ensure_ascii=False).encode("utf-8")) for page in pages]
        client = KaipanlaClient(retries=0)
        with patch.object(client.pacer, "wait"), patch(
            "kaipanla_plate.client.urlopen", side_effect=responses
        ) as open_url:
            result = client.fetch_board_members({"板块代码": "801001", "板块名称": "银行"})

        self.assertEqual(result["接口总数"], 3)
        self.assertEqual(result["数据日期"], ["2026-11-27"])
        self.assertEqual(result["成分股"], [("000001", "平安银行"), ("600000", "浦发银行"), ("600519", "贵州茅台")])
        self.assertEqual(open_url.call_count, 2)

    def test_historical_interval_request_sends_date_range_and_page(self) -> None:
        response = io.BytesIO(b'{"errcode":0,"Count":0,"list":[]}')
        client = KaipanlaClient(retries=0)
        with patch.object(client.pacer, "wait"), patch(
            "kaipanla_plate.client.urlopen", return_value=response
        ) as open_url:
            client.fetch_historical_stock_ranking_page(
                day="20261127", start_time="0925", end_time="0930", quota_type=1,
                sort_type=1, index=2000, page_size=100, include_gem=True,
            )

        request = open_url.call_args.args[0]
        fields = parse_qs(request.data.decode("utf-8"), keep_blank_values=True)
        self.assertEqual(fields["c"], ["HisStockRanking"])
        self.assertEqual(fields["a"], ["HisRankingInfo_W8"])
        self.assertEqual(fields["Date"], ["20261127"])
        self.assertEqual(fields["RStart"], ["0925"])
        self.assertEqual(fields["REnd"], ["0930"])
        self.assertEqual(fields["index"], ["2000"])
        self.assertEqual(fields["st"], ["100"])
        self.assertEqual(fields["FilterGem"], ["1"])

    def test_tick_http_methods_use_apk_history_and_initial_page_forms(self) -> None:
        replies = [
            io.BytesIO(b'{"errcode":0,"Count":0,"fb":[]}'),
            io.BytesIO(b'{"errcode":0,"Count":0,"fb":[]}'),
        ]
        client = KaipanlaClient(retries=0)
        with patch.object(client.pacer, "wait"), patch(
            "kaipanla_plate.client.urlopen", side_effect=replies
        ) as open_url:
            client.fetch_historical_stock_tick_payload("600000", "2026-11-27")
            client.fetch_stock_tick_page_payload("600000", index=-1, count=25)

        history_request = open_url.call_args_list[0].args[0]
        history_fields = parse_qs(history_request.data.decode("utf-8"), keep_blank_values=True)
        self.assertEqual(history_fields["c"], ["StockL2History"])
        self.assertEqual(history_fields["Day"], ["20261127"])
        page_request = open_url.call_args_list[1].args[0]
        page_fields = parse_qs(page_request.data.decode("utf-8"), keep_blank_values=True)
        self.assertEqual(page_fields["c"], ["StockL2Data"])
        self.assertEqual(page_fields["st"], ["25"])
        self.assertNotIn("Index", page_fields)
        self.assertNotIn("Type", page_fields)

    def test_membership_parameter_error_is_reported_with_server_message(self) -> None:
        response = io.BytesIO(b'{"errcode":1020,"errmsg":"bad parameters"}')
        client = KaipanlaClient(retries=0)
        with patch("kaipanla_plate.client.urlopen", return_value=response):
            with self.assertRaises(APIResponseError) as caught:
                client.fetch_board_members({"板块代码": "801001", "板块名称": "芯片"})
        self.assertEqual(caught.exception.errcode, "1020")
        self.assertIn("bad parameters", str(caught.exception))


class MembershipFailFastTests(unittest.TestCase):
    def test_endpoint_error_stops_before_next_board(self) -> None:
        class FailingClient:
            request_count = 0

            def fetch_board_members(self, board):
                self.request_count += 1
                raise APIResponseError("1020", "bad parameters", board["板块代码"])

        client = FailingClient()
        boards = [
            {"板块代码": "801001", "板块名称": "芯片"},
            {"板块代码": "801002", "板块名称": "第二个板块"},
        ]
        with tempfile.TemporaryDirectory() as directory:
            completed, errors, checkpoint = _fetch_memberships(
                client, boards, raw_dir=Path(directory), restart=False
            )
            self.assertTrue(checkpoint.exists())
        self.assertEqual(client.request_count, 1)
        self.assertEqual(completed, {})
        self.assertEqual(len(errors), 1)


if __name__ == "__main__":
    unittest.main()
