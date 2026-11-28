from __future__ import annotations

import unittest
from pathlib import Path

import kaipanla_plate
from kaipanla_plate import (
    FeedMessage,
    FeedMessageKind,
    FeedType,
    SubscriptionPlan,
    SubscriptionSpec,
    fetch_socket_stock_boards,
)


class PublicPackageApiTests(unittest.TestCase):
    def test_public_capture_and_subscription_symbols_are_exported(self) -> None:
        expected = {
            "KaipanlaMarketDataClient",
            "fetch_socket_hierarchy",
            "fetch_socket_stock_boards",
            "fetch_realtime_stock_quotes",
            "fetch_auction_bidding",
            "fetch_stock_detail",
            "fetch_limit_up_ladder",
            "SubscriptionSpec",
            "SubscriptionPlan",
            "SubscriptionService",
            "FeedMessage",
            "FeedType",
            "FeedMessageKind",
            "download_historical_stock_list",
            "fetch_historical_stock_list_page",
            "download_historical_stock_ticks",
            "fetch_historical_stock_ticks",
            "fetch_stock_tick_page",
            "normalize_stock_tick_payload",
        }
        self.assertTrue(expected.issubset(set(kaipanla_plate.__all__)))
        for symbol in expected:
            self.assertTrue(hasattr(kaipanla_plate, symbol), symbol)

    def test_related_board_lookup_rejects_bad_stock_id_before_io(self) -> None:
        with self.assertRaisesRegex(ValueError, "stock_id"):
            fetch_socket_stock_boards(None, Path("unused-raw-dir"), "600/000")

    def test_subscription_plan_normalizes_filters_and_enforces_row_budget(self) -> None:
        plan = SubscriptionPlan.from_mapping(
            {
                "schema_version": "1.0",
                "max_active_feeds": 2,
                "max_total_rows": 150,
                "startup_stagger_seconds": 1.25,
                "subscriptions": [
                    {
                        "feed_type": "realtime_stocks",
                        "name": "主力净额前100",
                        "params": {"quota_type": 1, "count": 100, "filters": {"st_type": 1}},
                    }
                ],
            }
        )
        self.assertEqual(plan.subscriptions[0].params["st_type"], 1)
        self.assertEqual(plan.subscriptions[0].requested_rows, 100)
        self.assertEqual(plan.startup_stagger_seconds, 1.25)
        with self.assertRaisesRegex(ValueError, "max_total_rows"):
            SubscriptionPlan(plan.subscriptions, max_total_rows=99)

    def test_feed_message_serializes_version_sequence_and_payload(self) -> None:
        spec = SubscriptionSpec(
            FeedType.AUCTION,
            {"order_type": 18, "count": 30},
            name="涨停委买额",
        )
        message = FeedMessage.create(
            feed_id=spec.feed_id,
            feed_type=FeedType.AUCTION,
            kind=FeedMessageKind.SNAPSHOT,
            sequence=1,
            payload={"items": [{"stock_id": "600000"}]},
            received_at="2026-11-28T10:00:00+08:00",
        ).to_dict()
        self.assertEqual(message["schema_version"], "1.0")
        self.assertEqual(message["kind"], "snapshot")
        self.assertEqual(message["sequence"], 1)
        self.assertEqual(message["payload"]["items"][0]["stock_id"], "600000")


if __name__ == "__main__":
    unittest.main()
