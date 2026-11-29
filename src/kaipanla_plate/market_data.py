"""Additional APK HTTP market-data methods using the shared paced client."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import re
from typing import Any, Literal

from .client import APIResponseError, HISTORY_URL, HQ_URL, KaipanlaClient


LHB_URL = "https://applhb.kaipanla.com/w1/api/index.php"
SHANGHAI = timezone(timedelta(hours=8))

_HISTORICAL_LADDER_TYPES = {
    "auction": (8, 18),
    "limit_up": (1, 6),
    "broken": (2, 4),
    "floor": (3, 6),
    "ever_floor": (5, 4),
}


def _stock_id(value: str) -> str:
    result = str(value).strip()
    if not re.fullmatch(r"[0-9A-Za-z._-]{1,24}", result):
        raise ValueError("stock_id must contain 1-24 letters, digits, dots, underscores or hyphens")
    return result


def _date_string(value: str | date | datetime, name: str = "day") -> str:
    if isinstance(value, datetime):
        result = value.date().isoformat()
    elif isinstance(value, date):
        result = value.isoformat()
    else:
        result = str(value).strip()
    result = result.replace("/", "-")
    if re.fullmatch(r"\d{8}", result):
        result = f"{result[:4]}-{result[4:6]}-{result[6:8]}"
    try:
        return date.fromisoformat(result).isoformat()
    except ValueError as exc:
        raise ValueError(f"{name} must use YYYY-MM-DD or YYYYMMDD") from exc


def _integer(value: int, name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return value


def _selector(value: int | str, name: str) -> str:
    """Validate a numeric selector while preserving the wire API's string form."""
    if isinstance(value, bool) or not re.fullmatch(r"\d+", str(value).strip()):
        raise ValueError(f"{name} must be a non-negative integer")
    return str(int(str(value).strip()))


def _flag(value: bool, name: str) -> str:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a boolean")
    return "1" if value else "0"


def _time_string(value: str, name: str) -> str:
    raw = str(value).strip()
    digits = raw.replace(":", "")
    if not re.fullmatch(r"\d{4}(?:\d{2})?", digits):
        raise ValueError(f"{name} must use HH:MM, HHMM, or HHMMSS")
    hour, minute = int(digits[:2]), int(digits[2:4])
    second = int(digits[4:6]) if len(digits) == 6 else 0
    if hour > 23 or minute > 59 or second > 59:
        raise ValueError(f"{name} is not a valid time")
    return f"{hour:02d}:{minute:02d}"


class KaipanlaMarketDataClient:
    """Expose additional market-data capabilities over the current APK protocol.

    ``client`` can be shared with other data calls so all requests use the same
    minimum request interval, retry policy and generated DeviceID. Account-only
    endpoints accept explicit ``user_id`` and ``token`` values; the default is
    the APK guest identity (both are ``"0"``).
    """

    def __init__(
        self,
        client: KaipanlaClient | None = None,
        *,
        user_id: str = "0",
        token: str = "0",
    ) -> None:
        self.client = client or KaipanlaClient()
        self.user_id = str(user_id or "0")
        self.token = str(token or "0")

    def _request(
        self,
        endpoint: str,
        action: str,
        params: dict[str, Any] | None = None,
        *,
        host: Literal["hq", "history", "lhb"] = "hq",
    ) -> dict[str, Any]:
        url = {"hq": HQ_URL, "history": HISTORY_URL, "lhb": LHB_URL}[host]
        request_params = {
            "c": endpoint,
            "a": action,
            **{key: str(value) for key, value in (params or {}).items() if value is not None},
            "UserID": self.user_id,
            "Token": self.token,
        }
        payload = self.client.post_json(url, request_params)
        errcode = str(payload.get("errcode", "0"))
        if errcode not in ("", "0"):
            raise APIResponseError(errcode, str(payload.get("errmsg", "")), f"{endpoint}/{action}")
        return payload

    def get_plate_ranking(
        self,
        ranking_type: int | str = 1,
        target_date: str | date | datetime | None = None,
        page_size: int = 30,
        page_index: int = 0,
        *,
        sort_type: int = 1,
        zstype: int = 7,
        start_time: str | None = None,
        end_time: str | None = None,
    ) -> dict[str, Any]:
        """Get the APK board ranking (Type 1 strength, 4 turnover, 5 net amount)."""
        ranking = _selector(ranking_type, "ranking_type")
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        if sort_type not in (0, 1) or isinstance(sort_type, bool):
            raise ValueError("sort_type must be 0 or 1")
        params: dict[str, Any] = {
            "Type": ranking,
            "ZSType": _selector(zstype, "zstype"),
            "Index": str(page_index),
            "st": str(page_size),
            "Order": str(sort_type),
        }
        if target_date is not None:
            params["Date"] = _date_string(target_date, "target_date")
        if start_time is not None or end_time is not None:
            if not start_time or not end_time:
                raise ValueError("start_time and end_time must be provided together")
            params["RStart"] = str(start_time)
            params["REnd"] = str(end_time)
        return self._request(
            "ZhiShuRanking", "RealRankingInfo", params,
            host="history" if target_date is not None else "hq",
        )

    def get_historical_plate_ranking(
        self,
        target_date: str | date | datetime,
        *,
        ranking_type: int | str = 1,
        zstype: int = 7,
        page_size: int = 50,
        page_index: int = 0,
        sort_type: int = 1,
    ) -> dict[str, Any]:
        """Get a dated APK RealRankingInfo board ranking page."""
        return self.get_plate_ranking(
            ranking_type, target_date, page_size, page_index,
            sort_type=sort_type, zstype=zstype,
        )

    def get_historical_board_members(
        self,
        plate_id: str,
        target_date: str | date | datetime,
        *,
        page_size: int = 30,
        page_index: int = 0,
    ) -> dict[str, Any]:
        """Get the APK's dated constituent stock page for one board."""
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        return self._request("ZhiShuRanking", "ZhiShuStockList_W8", {
            "Type": "6", "IsKZZType": "0", "Order": "1", "Index": str(page_index),
            "st": str(page_size), "Date": _date_string(target_date, "target_date"),
            "IsZZ": "0", "PlateID": str(plate_id), "TSZB": "0", "TSZB_Type": "0",
            "filterType": "0",
        }, host="history")

    def get_sub_plates(
        self,
        plate_id: str = "801595",
        *,
        target_date: str | date | datetime | None = None,
        end_date: str | date | datetime | None = None,
    ) -> dict[str, Any]:
        """Get a parent board's child plates; dated mode uses the APK history host."""
        params: dict[str, Any] = {"PlateID": _stock_id(plate_id)}
        host: Literal["hq", "history"] = "hq"
        if end_date is not None:
            params["DEnd"] = _date_string(end_date, "end_date")
        if target_date is not None:
            params["Date"] = _date_string(target_date, "target_date")
            params["IsShow"] = "1"
            host = "history"
        return self._request("ZhiShuRanking", "SonPlate_Info", params, host=host)

    def get_plate_minute_data(
        self,
        plate_id: str = "801595",
        target_date: str | date | datetime | None = None,
        data_type: Literal["trend", "volume"] = "trend",
        *,
        time_cursor: str | None = None,
    ) -> dict[str, Any]:
        """Get APK incremental plate trend or volume data for a day."""
        if data_type not in ("trend", "volume"):
            raise ValueError("data_type must be 'trend' or 'volume'")
        action = "GetTrendIncremental" if data_type == "trend" else "GetVolTurIncremental"
        params: dict[str, Any] = {
            "StockID": _stock_id(plate_id),
            "Day": _date_string(target_date, "target_date") if target_date is not None else "",
        }
        if time_cursor is not None:
            params["Time"] = str(time_cursor)
        return self._request("ZhiShuL2Data", action, params,
                             host="history" if target_date is not None else "hq")

    def get_stock_dde(
        self,
        stock_code: str,
        historical: bool = False,
        page_size: int = 50,
        page_index: int = 0,
    ) -> dict[str, Any]:
        """Get a stock's current DDE or paged historical DDE series."""
        stock_code = _stock_id(stock_code)
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        if historical:
            return self._request("StockLineData", "GetDaDanKLine2New", {
                "StockID": stock_code, "Type": "d", "st": str(page_size),
                "Index": str(page_index),
            }, host="history")
        return self._request("StockLineData", "GetKLineTodayDaDanNew", {
            "StockID": stock_code, "Type": "d",
        })

    def get_stock_limit_reason(
        self,
        stock_code: str,
        kline: bool = False,
        *,
        page_size: int = 1,
        page_index: int = 0,
    ) -> dict[str, Any]:
        """Get the APK single-stock limit reason or historical reason list."""
        stock_code = _stock_id(stock_code)
        if kline:
            return self._request("StockLineData", "GetKLineZhangTing", {"StockID": stock_code})
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        return self._request("HisLimitResumption", "GetDayZhangTing", {
            "StockID": stock_code, "st": str(page_size), "Index": str(page_index),
        }, host="history")

    def get_stock_limit_gene(self, stock_code: str = "300968") -> dict[str, Any]:
        """Get the APK stock limit-up gene data."""
        return self._request("StockL2Data", "GetZhangTingGene", {"StockID": _stock_id(stock_code)})

    def get_stock_gene(self, stock_code: str = "300968") -> dict[str, Any]:
        """Get the stock's limit-up gene data."""
        return self.get_stock_limit_gene(stock_code)

    def get_dragon_tiger_list(self) -> dict[str, Any]:
        """Get the current Dragon-Tiger (龙虎榜) stock list."""
        return self._request("LongHuBang", "UpdateList", host="lhb")

    def get_key_monitoring_stocks(self) -> dict[str, Any]:
        """Get the current stock list in the key-monitoring view."""
        return self._request("StockBidYiDong", "GetYDTP_ZDJK_Today")

    def get_historical_key_monitoring_stocks(
        self,
        target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get the key-monitoring stock list for one date."""
        return self._request("StockBidYiDong", "GetYDTP_ZDJK_His", {
            "Day": _date_string(target_date, "target_date"),
        }, host="history")

    def get_historical_dragon_tiger_list(
        self,
        target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get all Dragon-Tiger stocks for one trading date."""
        return self._request("LongHuBang", "GetStockList", {
            "Type": "2", "Time": _date_string(target_date, "target_date"),
            "Index": "0", "st": "500",
        }, host="lhb")

    def get_historical_dragon_tiger_institutions(
        self,
        target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get the institution tab for one Dragon-Tiger trading date."""
        return self._request("LongHuBang", "GetAgencyListV2", {
            "Time": _date_string(target_date, "target_date"),
            "Index": "0", "st": "500",
        }, host="lhb")

    def get_historical_dragon_tiger_businesses(
        self,
        target_date: str | date | datetime,
        page_size: int = 100,
        page_index: int = 0,
        *,
        business_type: int | str = 1,
    ) -> dict[str, Any]:
        """Get the business-seat tab for one Dragon-Tiger trading date."""
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        return self._request("LongHuBang", "GetBusinessList", {
            "Time": _date_string(target_date, "target_date"),
            "Index": str(page_index),
            "Type": _selector(business_type, "business_type"),
            "st": str(page_size),
        }, host="lhb")

    def get_historical_dragon_tiger_summary(
        self,
        target_date: str | date | datetime,
        *,
        business_type: int | str = 1,
    ) -> dict[str, Any]:
        """Get the three historical Dragon-Tiger tabs for one trading date.

        The result keeps each endpoint's raw response envelope under ``stocks``,
        ``institutions`` and ``business_seats``. The business-seat list is the
        date-level seat ranking returned by the service; it is not joined to
        individual stock rows.
        """
        day = _date_string(target_date, "target_date")
        return {
            "date": day,
            "stocks": self.get_historical_dragon_tiger_list(day),
            "institutions": self.get_historical_dragon_tiger_institutions(day),
            "business_seats": self.get_historical_dragon_tiger_businesses(
                day, page_size=500, business_type=business_type,
            ),
        }

    def get_dragon_tiger_stock(
        self,
        stock_code: str,
        target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get one stock's Dragon-Tiger details for a trading date."""
        return self._request("Stock", "GetNewOneStockInfo", {
            "Type": "0", "Time": _date_string(target_date, "target_date"),
            "StockID": _stock_id(stock_code),
        }, host="lhb")

    def get_dragon_tiger_comments(
        self,
        stock_code: str,
        target_date: str | date | datetime,
        page_size: int = 30,
        page_index: int = 0,
        *,
        comment_type: int = 1,
        sort_type: int = 0,
    ) -> dict[str, Any]:
        """Get a paged Dragon-Tiger comment list for a stock/date."""
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        _integer(comment_type, "comment_type")
        if sort_type not in (0, 1) or isinstance(sort_type, bool):
            raise ValueError("comment_type must be non-negative and sort_type must be 0 or 1")
        return self._request("Comments", "Get", {
            "Index": str(page_index), "st": str(page_size), "StockID": _stock_id(stock_code),
            "Day": _date_string(target_date, "target_date"), "Type": str(comment_type),
            "Tsort": str(sort_type),
        }, host="lhb")

    def get_limit_board_stats(
        self,
        historical: bool = False,
        target_date: str | date | datetime | None = None,
    ) -> dict[str, Any]:
        """Get current or dated limit-up ladder summary counts."""
        if historical and target_date is None:
            raise ValueError("target_date is required when historical=True")
        params = {"Day": _date_string(target_date, "target_date")} if historical else None
        return self._request("HisHomeDingPan" if historical else "HomeDingPan",
                             "DailyLimitIndex", params,
                             host="history" if historical else "hq")

    def get_limit_board_list(
        self,
        board_type: int | str = "5",
        historical: bool = False,
        target_date: str | date | datetime | None = None,
        page_size: int = 20,
        page_index: int = 0,
        not_limit: bool = False,
        *,
        sort_type: int | None = None,
    ) -> dict[str, Any]:
        """Get a current or historical limit-up/broken-board ladder page."""
        if historical and target_date is None:
            raise ValueError("target_date is required when historical=True")
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        if sort_type is None:
            sort_type = 0 if historical else 1
        if sort_type not in (0, 1) or isinstance(sort_type, bool):
            raise ValueError("sort_type must be 0 or 1")
        params: dict[str, Any] = {
            "Order": str(sort_type), "st": str(page_size), "Index": str(page_index),
            "PidType": _selector(board_type, "board_type"), "Type": "4" if historical else "5",
        }
        if historical:
            params["Day"] = _date_string(target_date, "target_date")
        endpoint = "DailyLimitPerformance2" if not_limit else "DailyLimitPerformance"
        return self._request("HisHomeDingPan" if historical else "HomeDingPan", endpoint,
                             params, host="history" if historical else "hq")

    def get_historical_ladder_list(
        self,
        category: Literal["auction", "limit_up", "broken", "floor", "ever_floor"],
        target_date: str | date | datetime,
        *,
        page_size: int = 20,
        page_index: int = 0,
        filters: dict[str, bool | int] | None = None,
    ) -> dict[str, Any]:
        """Get one APK ``HisDaBanList`` category page on a date."""
        try:
            pid_type, quota_type = _HISTORICAL_LADDER_TYPES[category]
        except KeyError as exc:
            raise ValueError(f"unsupported historical ladder category: {category}") from exc
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        filters = filters or {}
        filter_keys = {
            "include_st": "Is_st", "include_filter": "Filter",
            "include_motherboard": "FilterMotherboard", "include_tib": "FilterTIB",
            "include_gem": "FilterGem", "include_bjs": "FilterBJS",
        }
        unknown = set(filters) - set(filter_keys)
        if unknown:
            raise ValueError(f"unsupported historical ladder filters: {', '.join(sorted(unknown))}")
        params: dict[str, Any] = {
            "Order": "1", "st": str(page_size), "Index": str(page_index),
            "Is_st": "1", "PidType": str(pid_type), "Type": str(quota_type),
            "Day": _date_string(target_date, "target_date"),
        }
        for name, wire_name in filter_keys.items():
            if name in filters:
                value = filters[name]
                if not isinstance(value, bool) and (
                    not isinstance(value, int) or value not in (0, 1)
                ):
                    raise ValueError(f"{name} must be a boolean or 0/1")
                params[wire_name] = str(int(bool(value)))
        return self._request("HisHomeDingPan", "HisDaBanList", params, host="history")

    def get_market_volume(
        self,
        historical: bool = False,
        target_date: str | date | datetime | None = None,
        *,
        market_type: int = 0,
    ) -> dict[str, Any]:
        """Get current or historical market capacity/volume series."""
        if historical and target_date is None:
            raise ValueError("target_date is required when historical=True")
        _integer(market_type, "market_type")
        params: dict[str, Any] = {"Type": str(market_type)}
        if historical:
            params["Day"] = _date_string(target_date, "target_date")
        return self._request("HisHomeDingPan" if historical else "HomeDingPan",
                             "MarketCapacityKLine", params,
                             host="history" if historical else "hq")

    def get_market_open_stats(
        self,
        target_date: str | date | datetime,
        *,
        include_st: bool = True,
        include_filter: bool = False,
        include_motherboard: bool = False,
        include_gem: bool = False,
        include_tib: bool = False,
    ) -> dict[str, Any]:
        """Get the APK's historical market opening statistics for a day."""
        params = {
            "Is_st": _flag(include_st, "include_st"),
            "FilterMotherboard": _flag(include_motherboard, "include_motherboard"),
            "Filter": _flag(include_filter, "include_filter"),
            "FilterTIB": _flag(include_tib, "include_tib"),
            "FilterGem": _flag(include_gem, "include_gem"),
            "Day": _date_string(target_date, "target_date"),
        }
        return self._request("HisHomeDingPan", "GetNum", params, host="history")

    def get_historical_market_stock_counts(
        self, target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get historical market stage counts (HisZhangFuDetail)."""
        return self._request("HisHomeDingPan", "HisZhangFuDetail", {
            "Day": _date_string(target_date, "target_date"),
        }, host="history")

    def get_historical_market_weight_performance(
        self, target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get historical weight-stock performance."""
        return self._request("HisHomeDingPan", "WeightPerformance", {
            "Day": _date_string(target_date, "target_date"),
        }, host="history")

    def get_historical_market_open_counts(
        self,
        target_date: str | date | datetime,
        *,
        include_st: bool = True,
        include_filter: bool = False,
        include_motherboard: bool = False,
        include_gem: bool = False,
        include_tib: bool = False,
    ) -> dict[str, Any]:
        """Get historical market opening counts with the requested filters."""
        return self.get_market_open_stats(
            target_date,
            include_st=include_st,
            include_filter=include_filter,
            include_motherboard=include_motherboard,
            include_gem=include_gem,
            include_tib=include_tib,
        )

    def get_historical_market_weight_counts(
        self, target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get historical weight-stock performance counts."""
        return self.get_historical_market_weight_performance(target_date)

    def get_historical_market_pan_counts(
        self, target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get historical broad-market weight performance."""
        return self.get_historical_market_weight_performance(target_date)

    def get_historical_market_interval_ranking(
        self,
        start_date: str | date | datetime,
        end_date: str | date | datetime,
        *,
        page_size: int = 30,
        page_index: int = 0,
        ranking_type: int = 2,
        sort_type: int = 1,
        board: bool = False,
    ) -> dict[str, Any]:
        """Get the APK's date-range market-stock or board interval ranking."""
        start = _date_string(start_date, "start_date")
        end = _date_string(end_date, "end_date")
        if start > end:
            raise ValueError("start_date must not be later than end_date")
        _integer(page_size, "page_size", minimum=1)
        _integer(page_index, "page_index")
        _integer(ranking_type, "ranking_type")
        if sort_type not in (0, 1) or isinstance(sort_type, bool):
            raise ValueError("sort_type must be 0 or 1")
        return self._request("StockLineData", "GetInterviewsByDateZS" if board else "GetInterviewsByDateStock", {
            "Order": str(sort_type), "st": str(page_size), "DEnd": end,
            "Index": str(page_index), "DStart": start, "Type": str(ranking_type),
        }, host="history")

    def get_historical_plate_strength_ranking(
        self, target_date: str | date | datetime, *, page_size: int = 50,
        page_index: int = 0,
    ) -> dict[str, Any]:
        """Get historical board strength ranking (Type=1, ZSType=7)."""
        return self.get_historical_plate_ranking(
            target_date, ranking_type=1, zstype=7,
            page_size=page_size, page_index=page_index,
        )

    def get_historical_plate_a_ranking(
        self, target_date: str | date | datetime, *, page_size: int = 50,
        page_index: int = 0,
    ) -> dict[str, Any]:
        """Get historical board A-category ranking (Type=2, ZSType=4)."""
        return self.get_historical_plate_ranking(
            target_date, ranking_type=2, zstype=4,
            page_size=page_size, page_index=page_index,
        )

    def get_historical_plate_b_ranking(
        self, target_date: str | date | datetime, *, page_size: int = 50,
        page_index: int = 0,
    ) -> dict[str, Any]:
        """Get historical board B-category ranking (Type=2, ZSType=5)."""
        return self.get_historical_plate_ranking(
            target_date, ranking_type=2, zstype=5,
            page_size=page_size, page_index=page_index,
        )

    def get_historical_plate_rangs(
        self, target_date: str | date | datetime, *, page_size: int = 50,
        page_index: int = 0, ranking_type: int = 1,
    ) -> dict[str, Any]:
        """Get a historical board interval ranking."""
        day = _date_string(target_date, "target_date")
        return self.get_historical_market_interval_ranking(
            day, day, page_size=page_size, page_index=page_index,
            ranking_type=ranking_type, board=True,
        )

    def get_historical_pan_ranking(
        self, target_date: str | date | datetime, *, page_size: int = 30,
        page_index: int = 0, ranking_type: int = 2, sort_type: int = 1,
    ) -> dict[str, Any]:
        """Get a historical stock interval ranking."""
        day = _date_string(target_date, "target_date")
        return self.get_historical_market_interval_ranking(
            day, day, page_size=page_size, page_index=page_index,
            ranking_type=ranking_type, sort_type=sort_type, board=False,
        )

    def get_self_stock(self) -> dict[str, Any]:
        """Get the authenticated user's stock watchlist (account-scoped)."""
        return self._request("UserSelectStock", "GetAllUserSelStock", host="lhb")

    def get_historical_stock_ranking_page(
        self,
        *,
        day: str | date | datetime,
        start_time: str,
        end_time: str,
        quota_type: int = 1,
        sort_type: int = 1,
        index: int = 0,
        page_size: int = 30,
        ratio: int = 4,
        include_filter: bool = False,
        include_st: bool = False,
        include_motherboard: bool = False,
        include_gem: bool = False,
        include_tib: bool = False,
        include_bjs: bool = False,
    ) -> dict[str, Any]:
        """Get one raw historical all-stock ranking page for an intraday interval.

        Public dates/times accept readable separators; this endpoint's APK wire
        fields are compact YYYYMMDD and HHmm strings.
        """
        _integer(quota_type, "quota_type")
        _integer(sort_type, "sort_type")
        if sort_type not in (0, 1):
            raise ValueError("sort_type must be 0 or 1")
        _integer(index, "index")
        _integer(page_size, "page_size", minimum=1)
        _integer(ratio, "ratio")
        for name, value in (
            ("include_filter", include_filter), ("include_st", include_st),
            ("include_motherboard", include_motherboard), ("include_gem", include_gem),
            ("include_tib", include_tib), ("include_bjs", include_bjs),
        ):
            _flag(value, name)
        start = _time_string(start_time, "start_time")
        end = _time_string(end_time, "end_time")
        if start >= end:
            raise ValueError("start_time must be earlier than end_time")
        return self.client.fetch_historical_stock_ranking_page(
            day=_date_string(day, "day").replace("-", ""),
            start_time=start.replace(":", ""), end_time=end.replace(":", ""),
            quota_type=quota_type, sort_type=sort_type, index=index, page_size=page_size,
            ratio=ratio, include_filter=include_filter, include_st=include_st,
            include_motherboard=include_motherboard, include_gem=include_gem,
            include_tib=include_tib, include_bjs=include_bjs,
        )

    # Convenience methods grouped around the corresponding data capabilities.
    def get_bans_count(self) -> dict[str, Any]:
        return self.get_limit_board_stats()

    def get_historical_bans_count(self, target_date: str | date | datetime) -> dict[str, Any]:
        return self.get_limit_board_stats(True, target_date)

    def get_historical_market_volume(
        self, target_date: str | date | datetime, *, market_type: int = 0,
    ) -> dict[str, Any]:
        """Get historical market volume series for one date."""
        return self.get_market_volume(
            historical=True, target_date=target_date, market_type=market_type,
        )

    def get_bans(self, board_type: int | str = "5", *, page_size: int = 20,
                 page_index: int = 0) -> dict[str, Any]:
        return self.get_limit_board_list(board_type, page_size=page_size, page_index=page_index)

    def get_no_bans(self, board_type: int | str = "5", *, page_size: int = 20,
                    page_index: int = 0) -> dict[str, Any]:
        return self.get_limit_board_list(board_type, page_size=page_size,
                                         page_index=page_index, not_limit=True)

    def get_historical_auction(self, target_date: str | date | datetime, *,
                               page_size: int = 20, page_index: int = 0) -> dict[str, Any]:
        return self.get_historical_ladder_list("auction", target_date,
                                                page_size=page_size, page_index=page_index)

    def get_historical_limit_up(self, target_date: str | date | datetime, *,
                                board_type: int | str = "5", page_size: int = 20,
                                page_index: int = 0) -> dict[str, Any]:
        return self.get_limit_board_list(
            board_type, historical=True, target_date=target_date,
            page_size=page_size, page_index=page_index,
        )

    def get_historical_broken(self, target_date: str | date | datetime, *,
                              board_type: int | str = "5", page_size: int = 20,
                              page_index: int = 0) -> dict[str, Any]:
        # This category uses HisDaBanList; the historical no-bans method below
        # uses the separate DailyLimitPerformance2 action.
        return self.get_historical_ladder_list(
            "broken", target_date, page_size=page_size, page_index=page_index,
        )

    def get_historical_floor(self, target_date: str | date | datetime, *,
                             page_size: int = 20, page_index: int = 0) -> dict[str, Any]:
        return self.get_historical_ladder_list("floor", target_date,
                                                page_size=page_size, page_index=page_index)

    def get_historical_ever_floor(self, target_date: str | date | datetime, *,
                                  page_size: int = 20, page_index: int = 0) -> dict[str, Any]:
        return self.get_historical_ladder_list("ever_floor", target_date,
                                                page_size=page_size, page_index=page_index)

    def get_historical_open(self, target_date: str | date | datetime, *,
                            page_size: int = 20, page_index: int = 0) -> dict[str, Any]:
        """Get the historical auction ladder category."""
        return self.get_historical_auction(
            target_date, page_size=page_size, page_index=page_index,
        )

    def get_historical_have_floor(self, target_date: str | date | datetime, *,
                                  page_size: int = 20, page_index: int = 0) -> dict[str, Any]:
        """Get the historical ever-floor category."""
        return self.get_historical_ever_floor(
            target_date, page_size=page_size, page_index=page_index,
        )

    def get_ban_reason(self, stock_code: str) -> dict[str, Any]:
        """Get a stock's current limit-up reason."""
        return self.get_stock_limit_reason(stock_code, kline=True)

    def get_ban_reasons(self, stock_code: str) -> dict[str, Any]:
        """Get a stock's historical limit-up reason list."""
        return self.get_stock_limit_reason(stock_code, kline=False, page_size=1, page_index=0)

    def get_historical_bans(self, target_date: str | date | datetime, *,
                            board_type: int | str = "5", page_size: int = 20,
                            page_index: int = 0) -> dict[str, Any]:
        """Get the historical sealed-board list."""
        return self.get_historical_limit_up(
            target_date, board_type=board_type, page_size=page_size, page_index=page_index,
        )

    def get_historical_no_bans(self, target_date: str | date | datetime, *,
                               board_type: int | str = "5", page_size: int = 20,
                               page_index: int = 0) -> dict[str, Any]:
        """Get the historical broken-board list."""
        return self.get_limit_board_list(
            board_type, historical=True, target_date=target_date,
            page_size=page_size, page_index=page_index, not_limit=True,
        )

    def get_historical_market_counts(
        self, target_date: str | date | datetime,
    ) -> dict[str, Any]:
        """Get historical market counts based on weight-stock performance."""
        return self.get_historical_market_weight_performance(target_date)

    def get_historical_plate_interval(self, target_date: str | date | datetime, *,
                                      page_size: int = 50, page_index: int = 0,
                                      ranking_type: int = 1) -> dict[str, Any]:
        day = _date_string(target_date, "target_date")
        return self.get_historical_market_interval_ranking(
            day, day, page_size=page_size, page_index=page_index,
            ranking_type=ranking_type, board=True,
        )

    def get_historical_stock_interval(self, start_date: str | date | datetime,
                                      end_date: str | date | datetime, *,
                                      page_size: int = 30, page_index: int = 0,
                                      ranking_type: int = 2,
                                      sort_type: int = 1) -> dict[str, Any]:
        return self.get_historical_market_interval_ranking(
            start_date, end_date, page_size=page_size, page_index=page_index,
            ranking_type=ranking_type, sort_type=sort_type, board=False,
        )

    def get_historical_dragon_tiger_stock(
        self, stock_code: str, target_date: str | date | datetime,
    ) -> dict[str, Any]:
        return self.get_dragon_tiger_stock(stock_code, target_date)

    def get_historical_dragon_tiger_comments(
        self, stock_code: str, target_date: str | date | datetime,
        page_size: int = 30, page_index: int = 0,
    ) -> dict[str, Any]:
        return self.get_dragon_tiger_comments(stock_code, target_date,
                                               page_size, page_index)

    def get_historical_stock_dde(
        self, stock_code: str, page_size: int = 50, page_index: int = 0,
    ) -> dict[str, Any]:
        return self.get_stock_dde(stock_code, historical=True,
                                  page_size=page_size, page_index=page_index)

    def get_historical_stock(self, target_date: str | date | datetime,
                             *, start_time: str = "09:25", end_time: str = "09:30",
                             page_size: int = 30, page_index: int = 0,
                             quota_type: int = 1) -> dict[str, Any]:
        """Get a historical all-stock ranking page; defaults to the auction interval."""
        return self.get_historical_stock_ranking_page(
            day=target_date, start_time=start_time, end_time=end_time,
            quota_type=quota_type, index=page_index, page_size=page_size,
        )

    def get_historical_plate_members(self, plate_id: str,
                                     target_date: str | date | datetime,
                                     page_size: int = 30,
                                     page_index: int = 0) -> dict[str, Any]:
        return self.get_historical_board_members(
            plate_id, target_date, page_size=page_size, page_index=page_index,
        )

    def get_historical_plate_volume(self, plate_id: str,
                                    target_date: str | date | datetime,
                                    *, time_cursor: str | None = None) -> dict[str, Any]:
        return self.get_plate_minute_data(plate_id, target_date, "volume",
                                          time_cursor=time_cursor)

    def get_historical_plate_trend(self, plate_id: str,
                                   target_date: str | date | datetime,
                                   *, time_cursor: str | None = None) -> dict[str, Any]:
        return self.get_plate_minute_data(plate_id, target_date, "trend",
                                          time_cursor=time_cursor)
