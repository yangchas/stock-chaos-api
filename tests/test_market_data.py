from __future__ import annotations

import unittest

from kaipanla_plate import APIResponseError, KaipanlaMarketDataClient
from kaipanla_plate.client import HISTORY_URL, HQ_URL
from kaipanla_plate.market_data import LHB_URL


class FakeClient:
    def __init__(self, response: dict | None = None) -> None:
        self.calls: list[tuple[str, dict[str, str]]] = []
        self.response = response or {"errcode": "0", "list": []}
        self.history_stock_call: dict | None = None

    def post_json(self, url: str, params: dict[str, str]) -> dict:
        self.calls.append((url, params))
        return self.response

    def fetch_historical_stock_ranking_page(self, **kwargs: object) -> dict:
        self.history_stock_call = kwargs
        return {"errcode": "0", "list": []}


class MarketDataTests(unittest.TestCase):
    def setUp(self) -> None:
        self.transport = FakeClient()
        self.api = KaipanlaMarketDataClient(self.transport)

    def last_call(self) -> tuple[str, dict[str, str]]:
        return self.transport.calls[-1]

    def test_plate_ranking_uses_apk_real_ranking_and_history_host_for_date(self) -> None:
        self.api.get_plate_ranking(ranking_type=2, zstype=4)
        url, params = self.last_call()
        self.assertEqual(url, HQ_URL)
        self.assertEqual((params["c"], params["a"]), ("ZhiShuRanking", "RealRankingInfo"))
        self.assertEqual((params["Type"], params["ZSType"]), ("2", "4"))
        self.api.get_historical_plate_a_ranking("2026-11-27", page_size=50, page_index=2)
        url, params = self.last_call()
        self.assertEqual(url, HISTORY_URL)
        self.assertEqual(params["Date"], "2026-11-27")
        self.assertEqual((params["Type"], params["ZSType"]), ("2", "4"))

    def test_plate_children_and_incremental_plate_series(self) -> None:
        self.api.get_sub_plates("801595")
        self.assertEqual(self.last_call()[1]["a"], "SonPlate_Info")
        self.api.get_plate_minute_data("801595", data_type="trend", time_cursor="09:31")
        url, params = self.last_call()
        self.assertEqual(url, HQ_URL)
        self.assertEqual((params["c"], params["a"], params["Time"]),
                         ("ZhiShuL2Data", "GetTrendIncremental", "09:31"))
        self.api.get_historical_plate_volume("801595", "2026-11-27")
        url, params = self.last_call()
        self.assertEqual(url, HISTORY_URL)
        self.assertEqual((params["a"], params["Day"]), ("GetVolTurIncremental", "2026-11-27"))
        self.api.get_historical_plate_members("801595", "2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "ZhiShuStockList_W8")

    def test_stock_dde_limit_reason_and_gene(self) -> None:
        self.api.get_stock_dde("600000")
        self.assertEqual(self.last_call()[1]["a"], "GetKLineTodayDaDanNew")
        self.api.get_historical_stock_dde("600000", page_size=25, page_index=1)
        url, params = self.last_call()
        self.assertEqual(url, HISTORY_URL)
        self.assertEqual((params["a"], params["Type"], params["Index"]),
                         ("GetDaDanKLine2New", "d", "1"))
        self.api.get_ban_reason("600000")
        self.assertEqual((self.last_call()[0], self.last_call()[1]["a"]),
                         (HQ_URL, "GetKLineZhangTing"))
        self.api.get_ban_reasons("600000")
        self.assertEqual((self.last_call()[0], self.last_call()[1]["a"]),
                         (HISTORY_URL, "GetDayZhangTing"))
        self.api.get_stock_gene("300968")
        self.assertEqual(self.last_call()[1]["a"], "GetZhangTingGene")

    def test_live_and_historical_limit_up_and_broken_board_lists(self) -> None:
        self.api.get_bans("3", page_size=40, page_index=2)
        url, params = self.last_call()
        self.assertEqual(url, HQ_URL)
        self.assertEqual((params["a"], params["PidType"], params["Index"]),
                         ("DailyLimitPerformance", "3", "2"))
        self.api.get_no_bans("2")
        self.assertEqual(self.last_call()[1]["a"], "DailyLimitPerformance2")
        self.api.get_historical_bans("2026-11-27", board_type="4")
        url, params = self.last_call()
        self.assertEqual(url, HISTORY_URL)
        self.assertEqual((params["a"], params["Type"], params["PidType"]),
                         ("DailyLimitPerformance", "4", "4"))
        self.api.get_historical_no_bans("2026-11-27", board_type="4")
        self.assertEqual(self.last_call()[1]["a"], "DailyLimitPerformance2")

    def test_historical_ladder_categories_use_his_da_ban_list(self) -> None:
        expected = {
            "auction": ("8", "18"), "limit_up": ("1", "6"),
            "broken": ("2", "4"), "floor": ("3", "6"),
            "ever_floor": ("5", "4"),
        }
        for category, (pid_type, quota_type) in expected.items():
            with self.subTest(category=category):
                self.api.get_historical_ladder_list(category, "2026-11-27")
                url, params = self.last_call()
                self.assertEqual(url, HISTORY_URL)
                self.assertEqual((params["a"], params["PidType"], params["Type"]),
                                 ("HisDaBanList", pid_type, quota_type))
        self.api.get_historical_open("2026-11-27")
        self.assertEqual(self.last_call()[1]["Type"], "18")
        self.api.get_historical_broken("2026-11-27")
        self.assertEqual((self.last_call()[1]["a"], self.last_call()[1]["PidType"]),
                         ("HisDaBanList", "2"))
        self.api.get_historical_have_floor("2026-11-27")
        self.assertEqual(self.last_call()[1]["PidType"], "5")

    def test_market_statistics_and_interval_rankings(self) -> None:
        self.api.get_bans_count()
        self.assertEqual((self.last_call()[0], self.last_call()[1]["a"]),
                         (HQ_URL, "DailyLimitIndex"))
        self.api.get_historical_bans_count("2026-11-27")
        self.assertEqual((self.last_call()[0], self.last_call()[1]["Day"]),
                         (HISTORY_URL, "2026-11-27"))
        self.api.get_historical_market_open_counts("2026-11-27", include_gem=True)
        url, params = self.last_call()
        self.assertEqual((url, params["a"], params["FilterGem"]),
                         (HISTORY_URL, "GetNum", "1"))
        self.api.get_historical_market_stock_counts("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "HisZhangFuDetail")
        self.api.get_historical_market_weight_counts("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "WeightPerformance")
        self.api.get_historical_market_counts("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "WeightPerformance")
        self.api.get_historical_market_pan_counts("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "WeightPerformance")
        self.api.get_historical_market_volume("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "MarketCapacityKLine")
        self.api.get_historical_plate_rangs("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "GetInterviewsByDateZS")
        self.api.get_historical_pan_ranking("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "GetInterviewsByDateStock")
        self.api.get_historical_stock_interval("2026-11-03", "2026-11-27")
        self.assertEqual(self.last_call()[1]["DStart"], "2026-11-03")
        self.api.get_historical_plate_interval("2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "GetInterviewsByDateZS")

    def test_historical_all_stock_ranking_delegates_to_existing_client_method(self) -> None:
        self.api.get_historical_stock("2026-11-27", page_size=100, page_index=3)
        self.assertEqual(self.transport.history_stock_call["day"], "20261127")
        self.assertEqual(self.transport.history_stock_call["page_size"], 100)
        self.assertEqual(self.transport.history_stock_call["index"], 3)
        self.assertEqual(self.transport.history_stock_call["start_time"], "0925")
        self.assertEqual(self.transport.history_stock_call["end_time"], "0930")

    def test_dragon_tiger_endpoints_and_account_watchlist(self) -> None:
        self.api.get_dragon_tiger_list()
        self.assertEqual((self.last_call()[0], self.last_call()[1]["a"]),
                         (LHB_URL, "UpdateList"))
        self.api.get_historical_dragon_tiger_list("2026-11-27")
        url, params = self.last_call()
        self.assertEqual(url, LHB_URL)
        self.assertEqual((params["c"], params["a"]), ("LongHuBang", "GetStockList"))
        self.assertEqual((params["Type"], params["Time"], params["Index"], params["st"]),
                         ("2", "2026-11-27", "0", "500"))
        self.api.get_historical_dragon_tiger_stock("600000", "2026-11-27")
        self.assertEqual((self.last_call()[1]["a"], self.last_call()[1]["StockID"]),
                         ("GetNewOneStockInfo", "600000"))
        self.api.get_historical_dragon_tiger_comments("600000", "2026-11-27")
        self.assertEqual(self.last_call()[1]["a"], "Get")
        self.api.get_self_stock()
        self.assertEqual(self.last_call()[1]["a"], "GetAllUserSelStock")

    def test_historical_dragon_tiger_three_tab_summary(self) -> None:
        self.api.get_historical_dragon_tiger_institutions("2026-11-27")
        url, params = self.last_call()
        self.assertEqual(url, LHB_URL)
        self.assertEqual((params["c"], params["a"]),
                         ("LongHuBang", "GetAgencyListV2"))
        self.assertEqual((params["Time"], params["Index"], params["st"]),
                         ("2026-11-27", "0", "500"))

        self.api.get_historical_dragon_tiger_businesses(
            "2026-11-27", page_size=50, page_index=2, business_type=2,
        )
        url, params = self.last_call()
        self.assertEqual(url, LHB_URL)
        self.assertEqual((params["c"], params["a"]),
                         ("LongHuBang", "GetBusinessList"))
        self.assertEqual((params["Time"], params["Index"], params["Type"], params["st"]),
                         ("2026-11-27", "2", "2", "50"))

        summary = self.api.get_historical_dragon_tiger_summary("20261127")
        self.assertEqual(summary["date"], "2026-11-27")
        self.assertEqual(set(summary), {"date", "stocks", "institutions", "business_seats"})
        self.assertEqual(
            [call[1]["a"] for call in self.transport.calls[-3:]],
            ["GetStockList", "GetAgencyListV2", "GetBusinessList"],
        )
        self.assertEqual(self.transport.calls[-1][1]["st"], "500")

    def test_key_monitoring_endpoints_use_current_and_history_hosts(self) -> None:
        self.api.get_key_monitoring_stocks()
        url, params = self.last_call()
        self.assertEqual(url, HQ_URL)
        self.assertEqual((params["c"], params["a"]),
                         ("StockBidYiDong", "GetYDTP_ZDJK_Today"))

        self.api.get_historical_key_monitoring_stocks("2026-11-27")
        url, params = self.last_call()
        self.assertEqual(url, HISTORY_URL)
        self.assertEqual((params["c"], params["a"], params["Day"]),
                         ("StockBidYiDong", "GetYDTP_ZDJK_His", "2026-11-27"))

    def test_account_parameters_are_explicitly_passed_to_all_compat_calls(self) -> None:
        api = KaipanlaMarketDataClient(self.transport, user_id="123", token="abc")
        api.get_plate_ranking()
        _, params = self.last_call()
        self.assertEqual((params["UserID"], params["Token"]), ("123", "abc"))

    def test_api_error_is_raised_without_losing_context(self) -> None:
        api = KaipanlaMarketDataClient(FakeClient({"errcode": "1020", "errmsg": "denied"}))
        with self.assertRaises(APIResponseError) as caught:
            api.get_plate_ranking()
        self.assertEqual(caught.exception.errcode, "1020")
        self.assertIn("ZhiShuRanking/RealRankingInfo", str(caught.exception))

    def test_invalid_arguments_fail_before_network_io(self) -> None:
        invalid_calls = [
            lambda: self.api.get_plate_ranking(ranking_type="x"),
            lambda: self.api.get_sub_plates("bad/id"),
            lambda: self.api.get_stock_dde("600000", page_size=0),
            lambda: self.api.get_historical_stock("2026-13-01"),
            lambda: self.api.get_market_open_stats("2026-11-27", include_st=1),
            lambda: self.api.get_historical_market_interval_ranking(
                "2026-11-28", "2026-11-27"),
        ]
        for call in invalid_calls:
            with self.subTest(call=call):
                before = len(self.transport.calls)
                with self.assertRaises(ValueError):
                    call()
                self.assertEqual(len(self.transport.calls), before)


if __name__ == "__main__":
    unittest.main()
