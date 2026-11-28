"""Stable, storage- and web-independent feed contracts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from hashlib import sha256
import json
import math
import re
from typing import Any, Mapping


SCHEMA_VERSION = "1.0"


def _strict_int(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer")
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        raise ValueError(f"{name} must be an integer")
    if isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()):
        return int(value.strip())
    raise ValueError(f"{name} must be an integer")


def _strict_float(value: Any, name: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a finite number")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a finite number") from exc
    if not math.isfinite(result):
        raise ValueError(f"{name} must be a finite number")
    return result


class FeedType(str, Enum):
    REALTIME_STOCKS = "realtime_stocks"
    AUCTION = "auction"
    LIMIT_UP_LADDER = "limit_up_ladder"
    STOCK_DETAIL = "stock_detail"


class FeedMessageKind(str, Enum):
    SNAPSHOT = "snapshot"
    DELTA = "delta"
    UPDATE = "update"
    STATUS = "status"


def _normalise_params(feed_type: FeedType, raw: Mapping[str, Any]) -> dict[str, Any]:
    params = dict(raw)
    nested_filters = params.pop("filters", {})
    if not isinstance(nested_filters, Mapping):
        raise ValueError("filters must be an object")
    for key, value in nested_filters.items():
        if key in params and params[key] != value:
            raise ValueError(f"conflicting subscription parameter: {key}")
        params[key] = value

    defaults: dict[FeedType, dict[str, Any]] = {
        FeedType.REALTIME_STOCKS: {
            "quota_type": 0, "sort_type": 1, "limit_type": 0, "start": 0,
            "count": 30, "cx_type": 0, "st_type": 0, "zb_type": 0,
            "cyb_type": 0, "kcb_type": 0, "bjs_type": 1, "index_type": "",
        },
        FeedType.AUCTION: {
            "order_type": 18, "sort_type": 1, "start": 0, "count": 30,
            "cx_type": 0, "st_type": 0, "zb_type": 0, "cyb_type": 0, "kcb_type": 0,
        },
        FeedType.LIMIT_UP_LADDER: {"command_id": 2120, "order_type": 4, "sort_type": 0},
        FeedType.STOCK_DETAIL: {"kline_period": 1, "kline_count": 120},
    }
    result = {**defaults[feed_type], **params}

    allowed_fields = {
        FeedType.REALTIME_STOCKS: {
            "quota_type", "sort_type", "limit_type", "start", "count", "cx_type",
            "st_type", "zb_type", "cyb_type", "kcb_type", "bjs_type", "index_type",
        },
        FeedType.AUCTION: {
            "order_type", "sort_type", "start", "count", "cx_type", "st_type",
            "zb_type", "cyb_type", "kcb_type",
        },
        FeedType.LIMIT_UP_LADDER: {"command_id", "pid_type", "order_type", "sort_type"},
        FeedType.STOCK_DETAIL: {"stock_id", "kline_period", "kline_count"},
    }[feed_type]
    unknown = sorted(set(result) - allowed_fields)
    if unknown:
        raise ValueError(f"unsupported {feed_type.value} parameters: {', '.join(unknown)}")

    int_fields = {
        FeedType.REALTIME_STOCKS: (
            "quota_type", "sort_type", "limit_type", "start", "count", "cx_type",
            "st_type", "zb_type", "cyb_type", "kcb_type", "bjs_type",
        ),
        FeedType.AUCTION: (
            "order_type", "sort_type", "start", "count", "cx_type", "st_type",
            "zb_type", "cyb_type", "kcb_type",
        ),
        FeedType.LIMIT_UP_LADDER: ("command_id", "pid_type", "order_type", "sort_type"),
        FeedType.STOCK_DETAIL: ("kline_period", "kline_count"),
    }[feed_type]
    for key in int_fields:
        result[key] = _strict_int(result.get(key), f"{feed_type.value}.{key}")

    if feed_type in (FeedType.REALTIME_STOCKS, FeedType.AUCTION):
        if result["count"] < 1 or result["start"] < 0 or result["sort_type"] not in (0, 1):
            raise ValueError(f"{feed_type.value} requires count >= 1, start >= 0 and sort_type 0/1")
        if feed_type is FeedType.REALTIME_STOCKS and result["quota_type"] < 0:
            raise ValueError("realtime_stocks.quota_type cannot be negative")
        for key in ("cx_type", "st_type", "zb_type", "cyb_type", "kcb_type"):
            if result[key] not in (0, 1):
                raise ValueError(f"{feed_type.value}.{key} must be 0 or 1")
        if feed_type is FeedType.REALTIME_STOCKS and result["bjs_type"] not in (0, 1):
            raise ValueError("realtime_stocks.bjs_type must be 0 or 1")
    elif feed_type is FeedType.LIMIT_UP_LADDER:
        if result["command_id"] not in (2120, 2121) or result.get("pid_type") not in range(1, 6):
            raise ValueError("limit_up_ladder requires command_id 2120 or 2121 and pid_type 1-5")
        if result["order_type"] < 0 or result["sort_type"] not in (0, 1):
            raise ValueError("limit_up_ladder requires order_type >= 0 and sort_type 0/1")
    else:
        stock_id = str(result.get("stock_id", "")).strip()
        if not re.fullmatch(r"[0-9A-Za-z._-]{1,24}", stock_id):
            raise ValueError("stock_detail requires a valid stock_id")
        result["stock_id"] = stock_id
        if result["kline_period"] < 1 or result["kline_count"] < 1:
            raise ValueError("stock_detail kline_period and kline_count must be positive")

    if feed_type is FeedType.REALTIME_STOCKS:
        result["index_type"] = str(result.get("index_type", ""))
    try:
        json.dumps(result, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("subscription parameters must be finite JSON values") from exc
    return result


@dataclass(frozen=True)
class SubscriptionSpec:
    """A single upstream subscription definition.

    ``name`` is a human-readable label and does not affect the identity. Equal
    feed types with equal normalized parameters therefore share one feed key.
    """

    feed_type: FeedType | str
    params: Mapping[str, Any]
    name: str = ""
    _normalized: dict[str, Any] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        try:
            feed_type = FeedType(self.feed_type)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"unsupported feed_type: {self.feed_type}") from exc
        normalized = _normalise_params(feed_type, self.params)
        object.__setattr__(self, "feed_type", feed_type)
        object.__setattr__(self, "params", normalized.copy())
        object.__setattr__(self, "_normalized", normalized)

    @property
    def identity(self) -> str:
        canonical = json.dumps(
            {"feed_type": self.feed_type.value, "params": self._normalized},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return sha256(canonical.encode("utf-8")).hexdigest()

    @property
    def feed_id(self) -> str:
        return f"{self.feed_type.value}-{self.identity[:16]}"

    @property
    def requested_rows(self) -> int:
        if self.feed_type in (FeedType.REALTIME_STOCKS, FeedType.AUCTION):
            return int(self._normalized["count"])
        return 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "feed_id": self.feed_id,
            "feed_type": self.feed_type.value,
            "name": self.name or self.feed_id,
            "params": self._normalized.copy(),
        }


@dataclass(frozen=True)
class SubscriptionPlan:
    subscriptions: tuple[SubscriptionSpec, ...]
    max_active_feeds: int = 16
    max_total_rows: int = 500
    startup_stagger_seconds: float = 1.5

    def __post_init__(self) -> None:
        subscriptions = tuple(self.subscriptions)
        max_active_feeds = _strict_int(self.max_active_feeds, "max_active_feeds")
        max_total_rows = _strict_int(self.max_total_rows, "max_total_rows")
        startup_stagger_seconds = _strict_float(self.startup_stagger_seconds, "startup_stagger_seconds")
        if not subscriptions:
            raise ValueError("subscription plan must contain at least one feed")
        if max_active_feeds < 1 or len(subscriptions) > max_active_feeds:
            raise ValueError(
                f"subscription plan has {len(subscriptions)} feeds; max_active_feeds={max_active_feeds}"
            )
        identities = [spec.identity for spec in subscriptions]
        if len(identities) != len(set(identities)):
            raise ValueError("duplicate subscriptions with identical upstream parameters are not allowed")
        if max_total_rows < 1:
            raise ValueError("max_total_rows must be positive")
        requested_rows = sum(spec.requested_rows for spec in subscriptions)
        if requested_rows > max_total_rows:
            raise ValueError(
                f"subscription plan requests {requested_rows} rows; max_total_rows={max_total_rows}"
            )
        if startup_stagger_seconds < 0:
            raise ValueError("startup_stagger_seconds cannot be negative")
        object.__setattr__(self, "subscriptions", subscriptions)
        object.__setattr__(self, "max_active_feeds", max_active_feeds)
        object.__setattr__(self, "max_total_rows", max_total_rows)
        object.__setattr__(self, "startup_stagger_seconds", startup_stagger_seconds)

    @classmethod
    def from_mapping(cls, payload: Mapping[str, Any]) -> "SubscriptionPlan":
        if str(payload.get("schema_version", "1.0")) != "1.0":
            raise ValueError("unsupported subscription config schema_version")
        raw_specs = payload.get("subscriptions")
        legacy_rows_limit = payload.get("unique_stock_target", 500)
        if raw_specs is None and isinstance(payload.get("views"), list):
            # Accept the existing single-domain configs as a migration path.
            raw_specs = []
            for view in payload["views"]:
                if not isinstance(view, Mapping):
                    raise ValueError("legacy views entries must be objects")
                if "pid_type" in view:
                    feed_type = FeedType.LIMIT_UP_LADDER
                    excluded = {"name"}
                else:
                    feed_type = FeedType.REALTIME_STOCKS
                    excluded = {"id", "name", "metric_name", "array_position", "source_asset"}
                raw_specs.append({
                    "feed_type": feed_type.value,
                    "name": str(view.get("name") or view.get("id") or ""),
                    "params": {key: value for key, value in view.items() if key not in excluded},
                })
        if not isinstance(raw_specs, list):
            raise ValueError("subscription config requires a subscriptions array")
        specs: list[SubscriptionSpec] = []
        for index, raw in enumerate(raw_specs):
            if not isinstance(raw, Mapping):
                raise ValueError(f"subscriptions[{index}] must be an object")
            params = raw.get("params", {})
            if not isinstance(params, Mapping):
                raise ValueError(f"subscriptions[{index}].params must be an object")
            specs.append(
                SubscriptionSpec(
                    feed_type=str(raw.get("feed_type", "")),
                    params=params,
                    name=str(raw.get("name", "")),
                )
            )
        stagger = _strict_float(payload.get("startup_stagger_seconds", 1.5), "startup_stagger_seconds")
        max_feeds = _strict_int(payload.get("max_active_feeds", 16), "max_active_feeds")
        max_rows = _strict_int(payload.get("max_total_rows", legacy_rows_limit), "max_total_rows")
        return cls(tuple(specs), max_feeds, max_rows, stagger)


@dataclass(frozen=True)
class FeedMessage:
    """Versioned message emitted by the subscription core."""

    feed_id: str
    feed_type: FeedType
    kind: FeedMessageKind
    sequence: int
    received_at: str
    payload: Mapping[str, Any] = field(default_factory=dict)
    source_time: str = ""
    base_sequence: int | None = None
    connection_generation: int = 0
    state: str = ""
    error: str = ""
    schema_version: str = SCHEMA_VERSION

    @classmethod
    def create(
        cls,
        *,
        feed_id: str,
        feed_type: FeedType,
        kind: FeedMessageKind,
        sequence: int,
        payload: Mapping[str, Any] | None = None,
        source_time: Any = "",
        base_sequence: int | None = None,
        connection_generation: Any = 0,
        state: str = "",
        error: str = "",
        received_at: str | None = None,
    ) -> "FeedMessage":
        try:
            generation = int(connection_generation or 0)
        except (TypeError, ValueError):
            generation = 0
        return cls(
            feed_id=feed_id,
            feed_type=feed_type,
            kind=kind,
            sequence=sequence,
            received_at=received_at or datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds"),
            payload=dict(payload or {}),
            source_time=str(source_time or ""),
            base_sequence=base_sequence,
            connection_generation=generation,
            state=state,
            error=error,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "feed_id": self.feed_id,
            "feed_type": self.feed_type.value,
            "kind": self.kind.value,
            "sequence": self.sequence,
            "base_sequence": self.base_sequence,
            "received_at": self.received_at,
            "source_time": self.source_time,
            "connection_generation": self.connection_generation,
            "state": self.state,
            "error": self.error,
            "payload": dict(self.payload),
        }
