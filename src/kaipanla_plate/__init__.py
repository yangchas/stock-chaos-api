"""Kaipanla board data and APK-derived stock quote tools."""

from . import auth, socket_proto
from .auth import AuthSignHarness, create_auth_harness
from .client import APIResponseError, KaipanlaClient
from .market_data import KaipanlaMarketDataClient
from .challenge import (
    fetch_auction_bidding,
    fetch_kline_history,
    fetch_limit_up_ladder,
    fetch_realtime_stock_quotes,
    fetch_socket_hierarchy,
    fetch_socket_stock_boards,
    fetch_stock_detail,
)
from .core import (
    FeedMessage,
    FeedMessageKind,
    FeedType,
    SubscriptionPlan,
    SubscriptionService,
    SubscriptionSpec,
)
from .historical_stock_list import (
    download_historical_stock_list,
    fetch_historical_stock_list_page,
)
from .ticks import (
    download_historical_stock_ticks,
    fetch_historical_stock_ticks,
    fetch_stock_tick_page,
    normalize_stock_tick_payload,
)

__version__ = "0.9.1"

__all__ = [
    "APIResponseError",
    "AuthSignHarness",
    "KaipanlaClient",
    "auth",
    "create_auth_harness",
    "socket_proto",
    "KaipanlaMarketDataClient",
    "FeedMessage",
    "FeedMessageKind",
    "FeedType",
    "SubscriptionPlan",
    "SubscriptionService",
    "SubscriptionSpec",
    "fetch_auction_bidding",
    "fetch_kline_history",
    "fetch_limit_up_ladder",
    "fetch_realtime_stock_quotes",
    "fetch_socket_hierarchy",
    "fetch_socket_stock_boards",
    "fetch_stock_detail",
    "download_historical_stock_list",
    "fetch_historical_stock_list_page",
    "download_historical_stock_ticks",
    "fetch_historical_stock_ticks",
    "fetch_stock_tick_page",
    "normalize_stock_tick_payload",
]

