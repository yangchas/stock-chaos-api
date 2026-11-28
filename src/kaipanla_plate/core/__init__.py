"""Transport-neutral subscription APIs for Kaipanla feeds.

This package contains no web server or durable storage implementation. Upper
layers consume :class:`FeedMessage` objects from :class:`SubscriptionService`.
"""

from .contracts import FeedMessage, FeedMessageKind, FeedType, SubscriptionPlan, SubscriptionSpec
from .service import SubscriptionService

__all__ = [
    "FeedMessage",
    "FeedMessageKind",
    "FeedType",
    "SubscriptionPlan",
    "SubscriptionSpec",
    "SubscriptionService",
]
