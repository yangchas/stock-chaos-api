"""Low-frequency client for Kaipanla's public board and constituent APIs."""

from __future__ import annotations

import json
import threading
import time
import uuid
from datetime import datetime
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


BOARD_LIST_URL = "https://pclhb.kaipanla.com/w1/api/index.php"
HQ_URL = "https://apphq.kaipanla.com/w1/api/index.php"
MEMBERSHIP_URL = HQ_URL
HISTORY_URL = "https://apphis.kaipanla.com/w1/api/index.php"
REFERER = "https://www.kaipanla.com/page/"
USER_AGENT = "okhttp/4.12.0"
PAGE_SIZE = 2000
APK_API_VERSION = "w49"
APK_VERSION = "6.4.20.1"


class RequestPacer:
    """Enforce a minimum interval between request starts across the client."""

    def __init__(self, interval: float = 1.0) -> None:
        if interval < 1.0:
            raise ValueError("Request interval must be at least 1 second")
        self.interval = interval
        self._next_at = 0.0
        self._lock = threading.Lock()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            scheduled = max(now, self._next_at)
            self._next_at = scheduled + self.interval
        delay = scheduled - time.monotonic()
        if delay > 0:
            time.sleep(delay)


class APIResponseError(RuntimeError):
    """An application-level error returned in a valid Kaipanla JSON response."""

    def __init__(self, errcode: str, errmsg: str, context: str = "") -> None:
        self.errcode = errcode
        self.errmsg = errmsg
        suffix = f" for {context}" if context else ""
        detail = f", errmsg={errmsg}" if errmsg else ""
        super().__init__(f"Kaipanla returned errcode={errcode}{detail}{suffix}")


class KaipanlaClient:
    """Read-only, anonymous Kaipanla API client with paced retries."""

    def __init__(
        self,
        interval: float = 1.0,
        timeout: float = 30.0,
        retries: int = 4,
        device_id: str | None = None,
    ):
        self.pacer = RequestPacer(interval)
        self.timeout = timeout
        self.retries = retries
        self.device_id = device_id or str(uuid.uuid4())
        self.request_count = 0

    def get_json(self, url: str, params: dict[str, str]) -> dict[str, Any]:
        return self._request_json(url, params, method="GET")

    def post_json(self, url: str, params: dict[str, str]) -> dict[str, Any]:
        """POST URL-encoded form fields, matching the APK's Volley requests."""
        apk_params = {
            **params,
            "DeviceID": self.device_id,
            "apiv": APK_API_VERSION,
            "PhoneOSNew": "1",
            "VerSion": APK_VERSION,
            "Red": "0",
        }
        return self._request_json(url, apk_params, method="POST")

    def _request_json(
        self,
        url: str,
        params: dict[str, str],
        *,
        method: str,
    ) -> dict[str, Any]:
        last_error: Exception | None = None
        for attempt in range(self.retries + 1):
            self.pacer.wait()
            encoded_params = urlencode(params).encode("utf-8")
            request = Request(
                f"{url}?{encoded_params.decode('ascii')}" if method == "GET" else url,
                data=encoded_params if method == "POST" else None,
                method=method,
                headers={
                    "User-Agent": USER_AGENT,
                    "Referer": REFERER,
                    "Accept": "application/json,*/*",
                    **(
                        {"Content-Type": "application/x-www-form-urlencoded; charset=UTF-8"}
                        if method == "POST"
                        else {}
                    ),
                },
            )
            self.request_count += 1
            try:
                with urlopen(request, timeout=self.timeout) as response:
                    raw = response.read()
                if not raw:
                    raise RuntimeError("Kaipanla returned an empty response")
                value = json.loads(raw)
                if not isinstance(value, dict):
                    raise RuntimeError("Kaipanla returned a non-object JSON response")
                return value
            except (HTTPError, URLError, TimeoutError, OSError, ValueError, RuntimeError) as exc:
                last_error = exc
                if attempt < self.retries:
                    time.sleep(min(2 ** attempt, 16))
        raise RuntimeError(f"Kaipanla request failed after {self.retries + 1} attempts: {last_error}")

    def fetch_boards(self) -> list[dict[str, str]]:
        payload = self.get_json(
            BOARD_LIST_URL,
            {"c": "Stock", "a": "GetSrarchStockMess"},
        )
        source_rows = payload.get("Plate")
        if not isinstance(source_rows, list):
            raise RuntimeError("Kaipanla board response has no Plate array")

        boards: dict[str, dict[str, str]] = {}
        for row in source_rows:
            if not isinstance(row, dict):
                continue
            board_id = str(row.get("s", "")).strip()
            board_name = str(row.get("n", "")).strip()
            if board_id and board_name:
                boards[board_id] = {"板块代码": board_id, "板块名称": board_name}
        if not boards:
            raise RuntimeError("Kaipanla board response contained no usable rows")
        return sorted(boards.values(), key=lambda row: row["板块代码"])

    def fetch_board_members(self, board: dict[str, str]) -> dict[str, Any]:
        board_id = board["板块代码"]
        members: dict[str, str] = {}
        data_dates: set[str] = set()
        expected_total: int | None = None
        start = 0

        for _page in range(100):
            payload = self.post_json(
                MEMBERSHIP_URL,
                {
                    "c": "ZhiShuRanking",
                    "a": "ZhiShuStockList_W8",
                    "Type": "1",
                    "IsKZZType": "0",
                    "Order": "0",
                    "PlateID": board_id,
                    "Index": str(start),
                    "st": str(PAGE_SIZE),
                    "old": "1",
                    "IsZZ": "0",
                    "filterType": "0",
                    "TSZB": "",
                    "TSZB_Type": "0",
                    "UserID": "0",
                    "Token": "0",
                },
            )
            errcode = str(payload.get("errcode", "0"))
            if errcode not in ("", "0"):
                errmsg = str(payload.get("errmsg", "")).strip()
                raise APIResponseError(errcode, errmsg, f"board {board_id}")
            try:
                total = int(payload.get("Count", 0) or 0)
            except (TypeError, ValueError) as exc:
                raise RuntimeError(f"Invalid Count for board {board_id}") from exc
            if expected_total is None:
                expected_total = total
            days = payload.get("Day")
            if isinstance(days, list):
                data_dates.update(str(day) for day in days if day)
            rows = payload.get("list")
            if not isinstance(rows, list):
                raise RuntimeError(f"Kaipanla response has no list array for board {board_id}")
            for row in rows:
                if not isinstance(row, list) or not row:
                    continue
                stock_id = str(row[0]).strip()
                stock_name = str(row[1]).strip() if len(row) > 1 else ""
                if stock_id:
                    members[stock_id] = stock_name
            if start + len(rows) >= total or not rows:
                break
            start += len(rows)
        else:
            raise RuntimeError(f"Pagination limit reached for board {board_id}")

        return {
            "板块代码": board_id,
            "板块名称": board["板块名称"],
            "接口总数": expected_total or 0,
            "数据日期": sorted(data_dates),
            "成分股": sorted(members.items()),
        }

    def fetch_historical_stock_ranking_page(
        self,
        *,
        day: str,
        start_time: str,
        end_time: str,
        quota_type: int,
        sort_type: int,
        index: int,
        page_size: int,
        ratio: int = 4,
        include_filter: bool = False,
        include_st: bool = False,
        include_motherboard: bool = False,
        include_gem: bool = False,
        include_tib: bool = False,
        include_bjs: bool = False,
    ) -> dict[str, Any]:
        """Fetch one APK-compatible page from the historical all-stock ranking."""
        payload = self.post_json(
            HISTORY_URL,
            {
                "c": "HisStockRanking",
                "a": "HisRankingInfo_W8",
                "Type": str(quota_type),
                "Ratio": str(ratio),
                "Order": str(sort_type),
                "Filter": "1" if include_filter else "0",
                "Isst": "1" if include_st else "0",
                "index": str(index),
                "st": str(page_size),
                "Date": day,
                "FilterMotherboard": "1" if include_motherboard else "0",
                "FilterGem": "1" if include_gem else "0",
                "FilterTIB": "1" if include_tib else "0",
                "FilterBJS": "1" if include_bjs else "0",
                "RStart": start_time,
                "REnd": end_time,
                "UserID": "0",
                "Token": "0",
            },
        )
        errcode = str(payload.get("errcode", "0"))
        if errcode not in ("", "0"):
            raise APIResponseError(errcode, str(payload.get("errmsg", "")), "historical stock ranking")
        if not isinstance(payload.get("list"), list):
            raise RuntimeError("Historical stock ranking response has no list array")
        return payload

    def fetch_historical_stock_tick_payload(self, stock_id: str, day: str) -> dict[str, Any]:
        """Fetch one stock's complete APK GetStockFenBi2 detail for one day.

        Args:
            stock_id: Kaipanla stock identifier.
            day: Trading day as YYYYMMDD or YYYY-MM-DD.

        Returns:
            Raw response mapping. Successful responses contain ``errcode``,
            ``Day``, ``Count``, ``total``, ``ttag``, and the positional ``fb``
            row array. A non-zero application code raises APIResponseError.

        The APK sends only StockID and Day for this historical call. Any intraday
        time-window selection must be applied to the returned ``fb`` rows locally.
        """
        stock_id = str(stock_id).strip()
        day = str(day).strip().replace("-", "")
        if not stock_id:
            raise ValueError("stock_id must not be empty")
        if len(day) != 8 or not day.isdigit():
            raise ValueError("day must use YYYYMMDD or YYYY-MM-DD")
        datetime.strptime(day, "%Y%m%d")
        payload = self.post_json(
            HISTORY_URL,
            {
                "c": "StockL2History",
                "a": "GetStockFenBi2",
                "StockID": stock_id,
                "Day": day,
                "UserID": "0",
                "Token": "0",
            },
        )
        _validate_stock_tick_payload(payload, f"historical ticks {stock_id} {day}")
        return payload

    def fetch_stock_tick_page_payload(
        self,
        stock_id: str,
        *,
        index: int = -1,
        count: int = 25,
        tick_type: int = 0,
    ) -> dict[str, Any]:
        """Fetch one current GetStockFenBi2 page using the APK HTTP interface.

        Args:
            stock_id: Kaipanla stock identifier.
            index: APK paging value; -1 requests the initial-page form.
            count: Requested page size, sent as ``st``.
            tick_type: APK ``Type`` value for indexed pages.

        Returns:
            Raw response mapping with the same ``fb`` positional rows as the
            historical API. Non-zero application codes raise APIResponseError.

        ``index=-1`` matches the APK's initial-page form (StockID and ``st``).
        Other indexes also send ``Index`` and ``Type``. This is an HTTP page
        request, not a push subscription.
        """
        stock_id = str(stock_id).strip()
        if not stock_id:
            raise ValueError("stock_id must not be empty")
        if index < -1:
            raise ValueError("index must be -1 or greater")
        if count < 1:
            raise ValueError("count must be positive")
        if tick_type < 0:
            raise ValueError("tick_type must be non-negative")
        params = {
            "c": "StockL2Data",
            "a": "GetStockFenBi2",
            "StockID": stock_id,
            "st": str(count),
            "UserID": "0",
            "Token": "0",
        }
        if index != -1:
            params["Index"] = str(index)
            params["Type"] = str(tick_type)
        payload = self.post_json(HQ_URL, params)
        _validate_stock_tick_payload(payload, f"current ticks {stock_id}")
        return payload


def _validate_stock_tick_payload(payload: dict[str, Any], context: str) -> None:
    errcode = str(payload.get("errcode", "0"))
    if errcode not in ("", "0"):
        raise APIResponseError(errcode, str(payload.get("errmsg", "")), context)
    if not isinstance(payload.get("fb"), list):
        raise RuntimeError(f"Kaipanla {context} response has no fb array")

