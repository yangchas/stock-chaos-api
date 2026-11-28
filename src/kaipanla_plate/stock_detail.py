"""Collect one stock's live APK quote-detail streams and materialize CSVs."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from .challenge import fetch_stock_detail
from .schema import (
    SCHEMA_VERSION,
    STOCK_DETAIL_KLINE_COLUMNS,
    STOCK_DETAIL_MONEY_FLOW_COLUMNS,
    STOCK_DETAIL_ORDERBOOK_COLUMNS,
    STOCK_DETAIL_PLATE_COLUMNS,
    STOCK_DETAIL_QUOTE_COLUMNS,
    STOCK_DETAIL_TIMELINE_COLUMNS,
    read_json,
    write_csv,
    write_json,
)


COMMAND_NAMES = {
    2005: "个股盘口",
    2010: "所属板块",
    2011: "主力资金分时",
    2015: "分钟委托档位",
    2001: "分时价格",
    2002: "分时成交量额",
    2400: "实时K线",
    2402: "历史K线",
}


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _day(value: Any) -> str:
    if value in (None, "", 0):
        return ""
    text = str(value)
    return text[:8] if text.isdigit() and len(text) >= 8 else text


def _sort_token(value: Any) -> tuple[int, Any]:
    text = str(value)
    digits = "".join(char for char in text if char.isdigit())
    return (0, int(digits)) if digits else (1, text)


class StockDetailCollector:
    """Apply pushed snapshots and atomically maintain stable current CSV views."""

    def __init__(self, stock_id: str, output_dir: Path, generated_at: str,
                 raw_file: str = "") -> None:
        self.stock_id = stock_id
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.generated_at = generated_at
        self.last_received_at = generated_at
        self.quote_received_at = generated_at
        prefix = f"stock_detail_{stock_id}"
        self.paths = {
            "quote": self.output_dir / f"{prefix}_quote_latest.csv",
            "plates": self.output_dir / f"{prefix}_plates.csv",
            "money_flow": self.output_dir / f"{prefix}_money_flow.csv",
            "timeline": self.output_dir / f"{prefix}_timeline.csv",
            "orderbook": self.output_dir / f"{prefix}_orderbook.csv",
            "kline": self.output_dir / f"{prefix}_kline.csv",
            "events": self.output_dir / f"{prefix}_events.jsonl",
            "manifest": self.output_dir / "manifest.json",
        }
        self.raw_file = raw_file
        self.diagnostics_file = ""
        self.connection_generations: set[int] = set()
        self.quote: dict[str, Any] | None = None
        self.plates: dict[int, dict[str, Any]] = {}
        self.money_flow: dict[str, dict[str, Any]] = {}
        self.timeline: dict[str, dict[str, Any]] = {}
        self.orderbook: dict[str, dict[str, Any]] = {}
        self.kline: dict[str, dict[str, Any]] = {}
        self.market_day = ""
        self.command_counts: dict[int, int] = {}
        self.changed_counts: dict[int, int] = {}
        self.event_count = 0
        self.event_stream = self.paths["events"].open("w", encoding="utf-8", newline="\n")
        self.event_stream.write("")
        self.flush()

    def close(self) -> None:
        if not self.event_stream.closed:
            self.event_stream.close()

    def _set_market_day(self, day: Any) -> bool:
        text = _day(day)
        if not text:
            return False
        changed = bool(self.market_day and text != self.market_day)
        if self.market_day and text != self.market_day:
            self.money_flow.clear()
            self.timeline.clear()
            self.orderbook.clear()
        self.market_day = text
        return changed

    def accept(self, snapshot: dict[str, Any]) -> None:
        command = int(snapshot["command"])
        received_at = str(snapshot.get("received_at", ""))
        self.connection_generations.add(int(snapshot.get("connection_generation", 1)))
        self.last_received_at = received_at or self.last_received_at
        data = snapshot["data"]
        if command not in COMMAND_NAMES:
            return
        if data.get("stock_id") and str(data["stock_id"]) != self.stock_id:
            raise RuntimeError(f"received stock {data['stock_id']} while subscribed to {self.stock_id}")

        changed_rows: list[dict[str, Any]] = []
        dataset = ""
        refresh_all = False
        if command == 2005:
            refresh_all = self._set_market_day(data.get("day"))
            self.quote = dict(data)
            self.quote_received_at = received_at or self.quote_received_at
            changed_rows = [data]
            dataset = "quote"
        elif command == 2010:
            items = data.get("items", [])
            indexes = [int(value) for value in data.get("indexes", [])]
            if not indexes:
                self.plates.clear()
                positions = list(range(len(items)))
            elif len(indexes) == len(items):
                positions = indexes
            else:
                raise RuntimeError(
                    f"command 2010 has {len(indexes)} indexes for {len(items)} plate items"
                )
            for position, item in zip(positions, items):
                normalized = dict(item)
                prior = self.plates.get(position, {})
                changed = {key: value for key, value in prior.items() if key != "received_at"} != normalized
                normalized["received_at"] = received_at
                self.plates[position] = normalized
                if changed:
                    changed_rows.append({"rank": position + 1, **normalized})
            max_size = int(data.get("max_size", 0))
            if max_size:
                for position in tuple(self.plates):
                    if position >= max_size:
                        del self.plates[position]
            dataset = "plates"
        elif command == 2011:
            refresh_all = self._set_market_day(data.get("day"))
            changed_rows = self._merge_rows(self.money_flow, data.get("items", []), "time", received_at)
            dataset = "money_flow"
        elif command == 2015:
            changed_rows = self._merge_rows(self.orderbook, data.get("items", []), "time", received_at)
            dataset = "orderbook"
        elif command == 2001:
            refresh_all = self._set_market_day(data.get("day"))
            for item in data.get("items", []):
                key = str(item.get("time", ""))
                if not key:
                    continue
                row = self.timeline.setdefault(key, {"time": key})
                changed = False
                for source, target in (("latest_raw", "latest_raw"),
                                       ("average_raw", "average_raw")):
                    if source in item and row.get(target) != item[source]:
                        row[target] = item[source]
                        changed = True
                if changed:
                    row["received_at"] = received_at
                    changed_rows.append(dict(row))
            dataset = "timeline"
        elif command == 2002:
            refresh_all = self._set_market_day(data.get("day"))
            for item in data.get("items", []):
                key = str(item.get("time", ""))
                if not key:
                    continue
                row = self.timeline.setdefault(key, {"time": key})
                changed = False
                for source, target in (("volume_raw", "volume_raw"),
                                       ("turnover_raw", "turnover_raw"),
                                       ("color_code", "color_code")):
                    if source in item and row.get(target) != item[source]:
                        row[target] = item[source]
                        changed = True
                if changed:
                    row["received_at"] = received_at
                    changed_rows.append(dict(row))
            dataset = "timeline"
        elif command in (2400, 2402):
            period = int(data.get("period", 0))
            for item in data.get("items", []):
                key = f"{period}:{item.get('day', '')}:{item.get('time', '')}"
                normalized = {"period": period, "source_command": command,
                              "received_at": received_at, **item}
                prior = self.kline.get(key)
                # A 2400 push is fresher than the initial 2402 history row.
                prior_values = {name: value for name, value in (prior or {}).items() if name != "received_at"}
                current_values = {name: value for name, value in normalized.items() if name != "received_at"}
                if prior is None or prior_values != current_values:
                    changed_rows.append(normalized)
                self.kline[key] = normalized
            dataset = "kline"

        self.command_counts[command] = self.command_counts.get(command, 0) + 1
        self.changed_counts[command] = self.changed_counts.get(command, 0) + len(changed_rows)
        self.event_count += 1
        event = {
            "captured_at": received_at,
            "stock_id": self.stock_id,
            "command": command,
            "command_name": COMMAND_NAMES[command],
            "connection_generation": int(snapshot.get("connection_generation", 1)),
            "market_day": self.market_day,
            "changed_count": len(changed_rows),
            "changes": changed_rows,
        }
        self.event_stream.write(_json(event) + "\n")
        self.event_stream.flush()
        self.flush(None if refresh_all else dataset)
        print(
            f"{self.stock_id} {COMMAND_NAMES[command]} cmd={command}: "
            f"changed={len(changed_rows)} captured={received_at}",
            flush=True,
        )

    @staticmethod
    def _merge_rows(state: dict[str, dict[str, Any]], rows: list[dict[str, Any]],
                    key_name: str, received_at: str) -> list[dict[str, Any]]:
        changed: list[dict[str, Any]] = []
        for item in rows:
            key = str(item.get(key_name, ""))
            if not key:
                continue
            normalized = dict(item)
            prior = state.get(key, {})
            is_changed = {name: value for name, value in prior.items() if name != "received_at"} != normalized
            normalized["received_at"] = received_at
            state[key] = normalized
            if is_changed:
                changed.append(normalized)
        return changed

    def _quote_row(self, captured_at: str) -> dict[str, Any] | None:
        if self.quote is None:
            return None
        value = self.quote
        book = value.get("book", {})
        return {
            "采集时间": self.quote_received_at,
            "个股代码": self.stock_id,
            "个股名称": value.get("stock_name", ""),
            "行情日期": _day(value.get("day")),
            "行情时间": value.get("time", ""),
            "停牌状态码": value.get("status", ""),
            "昨收原始值": value.get("pre_close_raw", ""),
            "最新价原始值": value.get("latest_raw", ""),
            "开盘价原始值": value.get("open_raw", ""),
            "最高价原始值": value.get("high_raw", ""),
            "最低价原始值": value.get("low_raw", ""),
            "涨停价原始值": value.get("high_limit_raw", ""),
            "跌停价原始值": value.get("low_limit_raw", ""),
            "成交量原始值": value.get("volume_raw", ""),
            "成交额原始值": value.get("turnover_raw", ""),
            "振幅原始值": value.get("amplitude_raw", ""),
            "换手率原始值": value.get("turnover_rate_raw", ""),
            "量比原始值": value.get("volume_ratio_raw", ""),
            "总市值原始值": value.get("market_cap_raw", ""),
            "流通市值原始值": value.get("float_market_cap_raw", ""),
            "实际流通市值原始值": value.get("real_float_market_cap_raw", ""),
            "均价原始值": value.get("average_price_raw", ""),
            "委比原始值": value.get("entrust_ratio_raw", ""),
            "市盈率原始值": value.get("pe_ratio_raw", ""),
            "市净率原始值": value.get("pb_ratio_raw", ""),
            "买盘JSON": _json(book.get("bids", [])),
            "卖盘JSON": _json(book.get("asks", [])),
            "盘口汇总JSON": _json({key: val for key, val in book.items() if key not in ("bids", "asks")}),
            "原始盘口字段_JSON": _json(value),
        }

    def flush(self, only: str | None = None) -> None:
        captured_at = self.last_received_at
        quote_row = self._quote_row(captured_at)
        if quote_row and only in (None, "quote"):
            write_csv(self.paths["quote"], STOCK_DETAIL_QUOTE_COLUMNS, [quote_row])

        def write_current(name: str, columns: tuple[str, ...], rows: Any) -> None:
            if only is None or only == name:
                write_csv(self.paths[name], columns, rows)

        write_current("plates", STOCK_DETAIL_PLATE_COLUMNS, (
            {
                "采集时间": item.get("received_at", captured_at),
                "个股代码": self.stock_id,
                "行情日期": self.market_day,
                "序号": position + 1,
                "板块代码": item.get("plate_id", ""),
                "板块名称": item.get("plate_name", ""),
                "板块涨跌幅原始值": item.get("plate_inc_rate", ""),
                "展示个股代码": item.get("stock_id", self.stock_id),
                "展示个股名称": item.get("stock_name", ""),
                "展示个股涨跌幅原始值": item.get("stock_inc_rate", ""),
                "关联类型代码": item.get("relation_type_code", ""),
            }
            for position, item in sorted(self.plates.items())
        ))
        write_current("money_flow", STOCK_DETAIL_MONEY_FLOW_COLUMNS, (
            {
                "采集时间": item.get("received_at", captured_at), "个股代码": self.stock_id,
                "行情日期": self.market_day, "时间": item.get("time", ""),
                "主力买入原始值": item.get("main_buy_raw", ""),
                "主力卖出原始值": item.get("main_sell_raw", ""),
                "主力净额原始值": item.get("main_net_raw", ""),
                "大单资金原始值": item.get("large_capital_raw", ""),
                "中单资金原始值": item.get("medium_capital_raw", ""),
                "小单资金原始值": item.get("small_capital_raw", ""),
                "超小单资金原始值": item.get("smallest_capital_raw", ""),
                "成交额原始值": item.get("turnover_raw", ""),
                "换手率原始值": item.get("volume_rate_raw", ""),
                "昨日计数原始值": item.get("yesterday_count_raw", ""),
            }
            for _, item in sorted(self.money_flow.items(), key=lambda pair: _sort_token(pair[0]))
        ))
        write_current("timeline", STOCK_DETAIL_TIMELINE_COLUMNS, (
            {
                "采集时间": item.get("received_at", captured_at), "个股代码": self.stock_id,
                "行情日期": self.market_day, "时间": key,
                "最新价原始值": item.get("latest_raw", ""),
                "均价原始值": item.get("average_raw", ""),
                "成交量原始值": item.get("volume_raw", ""),
                "成交额原始值": item.get("turnover_raw", ""),
                "颜色代码": item.get("color_code", ""),
            }
            for key, item in sorted(self.timeline.items(), key=lambda pair: _sort_token(pair[0]))
        ))
        write_current("orderbook", STOCK_DETAIL_ORDERBOOK_COLUMNS, (
            {
                "采集时间": item.get("received_at", captured_at), "个股代码": self.stock_id,
                "行情日期": self.market_day, "时间": item.get("time", ""),
                "买盘总量原始值": item.get("buy_total_raw", ""),
                "卖盘总量原始值": item.get("sell_total_raw", ""),
                "买盘总额原始值": item.get("buy_turnover_raw", ""),
                "卖盘总额原始值": item.get("sell_turnover_raw", ""),
                "买盘五档JSON": _json(item.get("bids", [])),
                "卖盘五档JSON": _json(item.get("asks", [])),
            }
            for _, item in sorted(self.orderbook.items(), key=lambda pair: _sort_token(pair[0]))
        ))
        write_current("kline", STOCK_DETAIL_KLINE_COLUMNS, (
            {
                "采集时间": item.get("received_at", captured_at), "个股代码": self.stock_id,
                "数据来源命令": item.get("source_command", ""),
                "周期代码": item.get("period", ""),
                "行情日期": _day(item.get("day", "")),
                "时间": item.get("time", ""),
                "开盘原始值": item.get("open_raw", ""),
                "收盘原始值": item.get("close_raw", ""),
                "最高原始值": item.get("high_raw", ""),
                "最低原始值": item.get("low_raw", ""),
                "成交量原始值": item.get("volume_raw", ""),
                "成交额原始值": item.get("turnover_raw", ""),
                "换手率原始值": item.get("turnover_rate_raw", ""),
                "K线附加指标原始值": item.get("extra_10_raw", ""),
                "涨停原因": item.get("limit_up_reason", ""),
                "涨停状态码": item.get("limit_up_state", ""),
                "原始K线字段_JSON": _json(item),
            }
            for _, item in sorted(self.kline.items(), key=lambda pair: _sort_token(pair[0]))
        ))
        self._write_manifest(captured_at, status="running")

    def _write_manifest(self, updated_at: str, status: str, error: str = "") -> None:
        manifest_path = self.paths["manifest"]
        manifest = read_json(manifest_path)
        manifest.setdefault("datasets", {})
        manifest.update({
            "schema_version": SCHEMA_VERSION,
            "source": "Kaipanla APK guest Socket",
            "generated_at": self.generated_at,
        })
        dataset = {
            "status": status,
            "stock_id": self.stock_id,
            "updated_at": updated_at,
            "commands": {str(key): value for key, value in sorted(self.command_counts.items())},
            "changed_rows": {str(key): value for key, value in sorted(self.changed_counts.items())},
            "event_count": self.event_count,
            "market_day": self.market_day,
            "files": {key: path.name for key, path in self.paths.items() if key != "manifest"},
            "rows": {
                "quote": int(self.quote is not None), "plates": len(self.plates),
                "money_flow": len(self.money_flow), "timeline": len(self.timeline),
                "orderbook": len(self.orderbook), "kline": len(self.kline),
            },
            "raw_file": self.raw_file,
            "diagnostics_file": self.diagnostics_file,
            "connection_generations": sorted(self.connection_generations),
            "reconnect_count": max(0, len(self.connection_generations) - 1),
            "note": "Numeric market fields are preserved in APK raw units; command 2015 contains timed five-level snapshots, not individual order IDs.",
        }
        if error:
            dataset["error"] = error
        manifest["datasets"][f"stock_detail_{self.stock_id}"] = dataset
        write_json(manifest_path, manifest)


def run_stock_detail(*, args: Any, analysis_dir: Path | None, output_dir: Path,
                     raw_dir: Path, snapshots_dir: Path, now: datetime,
                     generated_at: str) -> int:
    stock_id = str(args.stock_code).strip()
    collector = StockDetailCollector(stock_id, output_dir, generated_at)
    try:
        _, metadata = fetch_stock_detail(
            analysis_dir=analysis_dir,
            raw_dir=Path(raw_dir) / "stock_detail",
            stock_id=stock_id,
            duration=args.duration,
            timeout=args.timeout,
            kline_period=args.kline_period,
            kline_count=args.kline_count,
            on_update=collector.accept,
            collect_updates=False,
        )
        collector.raw_file = metadata.get("raw_file", "")
        collector.diagnostics_file = metadata.get("diagnostics_file", "")
        collector.connection_generations = set(metadata.get("connection_generations", []))
        final_status = "partial" if metadata.get("commands_missing") else "complete"
        collector._write_manifest(collector.last_received_at, status=final_status)
    except BaseException as exc:
        status = "interrupted" if isinstance(exc, KeyboardInterrupt) else "failed"
        collector._write_manifest(collector.last_received_at, status=status, error=str(exc))
        raise
    finally:
        collector.close()
    if not args.no_snapshot:
        from .sync import _snapshot

        snapshot_path = _snapshot(Path(output_dir), Path(snapshots_dir), now)
        print(f"快照：{snapshot_path}", flush=True)
    print(
        f"单股实时订阅：{stock_id}，收到 {metadata['update_count']} 条更新，"
        f"行情日期={collector.market_day or '未提供'}；文件位于 {output_dir}",
        flush=True,
    )
    if metadata.get("commands_missing"):
        print(f"本次未收到这些命令的响应：{metadata['commands_missing']}", flush=True)
    return 0
