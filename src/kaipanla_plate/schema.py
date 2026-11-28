"""Stable CSV and manifest schemas for Kaipanla data exports."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence


SCHEMA_VERSION = "1.9"

BOARD_COLUMNS = ("板块代码", "板块名称")
HIERARCHY_COLUMNS = (
    "板块代码",
    "板块名称",
    "父板块代码",
    "父板块名称",
    "数据日期",
)
MEMBERSHIP_COLUMNS = (
    "个股代码",
    "个股名称",
    "板块代码",
    "板块名称",
    "数据日期",
)
STOCK_BOARDS_COLUMNS = (
    "个股代码",
    "个股名称",
    "板块代码",
    "板块名称",
    "板块涨跌幅原始值",
    "展示个股代码",
    "展示个股名称",
    "展示个股涨跌幅原始值",
    "关联类型代码",
    "采集时间",
)
REALTIME_STOCK_COLUMNS = (
    "采集时间",
    "行情时间戳",
    "更新类型",
    "列表行索引",
    "交易日列表_JSON",
    "列表起始位置",
    "本页数量",
    "服务端总数",
    "行情指标类型代码",
    "排序方式代码",
    "列表过滤类型代码",
    "请求参数_JSON",
    "个股代码",
    "个股名称",
    "停牌状态码",
    "股票标签原文",
    "融资标签代码",
    "连板标签原文",
    "科创标签原文",
    "新股标签原文",
    "特殊标签原文",
    "可转债标签代码",
    "警示标签原文",
    "资讯标签原文",
    "指数贡献度原始值",
    "最新价原始值",
    "竞价量比原始值",
    "竞价金额原始值",
    "竞价涨幅原始值",
    "表头名称列表_JSON",
    "增量行索引列表_JSON",
    "行情指标原始值_JSON",
    "可转债指标原始值_JSON",
    "特色指标原始值_JSON",
    "竞价扩展对象_JSON",
    "竞价扩展对象原始值_HEX",
    "原始个股字段_JSON",
)

STOCK_DETAIL_QUOTE_COLUMNS = (
    "采集时间", "个股代码", "个股名称", "行情日期", "行情时间", "停牌状态码",
    "昨收原始值", "最新价原始值", "开盘价原始值", "最高价原始值", "最低价原始值",
    "涨停价原始值", "跌停价原始值", "成交量原始值", "成交额原始值", "振幅原始值",
    "换手率原始值", "量比原始值", "总市值原始值", "流通市值原始值", "实际流通市值原始值",
    "均价原始值", "委比原始值", "市盈率原始值", "市净率原始值", "买盘JSON", "卖盘JSON",
    "盘口汇总JSON", "原始盘口字段_JSON",
)
STOCK_DETAIL_PLATE_COLUMNS = (
    "采集时间", "个股代码", "行情日期", "序号", "板块代码", "板块名称",
    "板块涨跌幅原始值", "展示个股代码", "展示个股名称", "展示个股涨跌幅原始值",
    "关联类型代码",
)
STOCK_DETAIL_MONEY_FLOW_COLUMNS = (
    "采集时间", "个股代码", "行情日期", "时间", "主力买入原始值", "主力卖出原始值",
    "主力净额原始值", "大单资金原始值", "中单资金原始值", "小单资金原始值",
    "超小单资金原始值", "成交额原始值", "换手率原始值", "昨日计数原始值",
)
STOCK_DETAIL_TIMELINE_COLUMNS = (
    "采集时间", "个股代码", "行情日期", "时间", "最新价原始值", "均价原始值",
    "成交量原始值", "成交额原始值", "颜色代码",
)
STOCK_DETAIL_ORDERBOOK_COLUMNS = (
    "采集时间", "个股代码", "行情日期", "时间", "买盘总量原始值", "卖盘总量原始值",
    "买盘总额原始值", "卖盘总额原始值", "买盘五档JSON", "卖盘五档JSON",
)
HISTORICAL_AUCTION_NET_COLUMNS = (
    "交易日",
    "名次",
    "区间开始时间",
    "区间结束时间",
    "个股代码",
    "个股名称",
    "所属板块",
    "区间涨幅原始值",
    "区间成交额原始值",
    "2分钟成交额原始值",
    "主力买入原始值",
    "主力卖出原始值",
    "区间主力净额原始值",
)
HISTORICAL_STOCK_LIST_COLUMNS = (
    "交易日",
    "名次",
    "区间开始时间",
    "区间结束时间",
    "个股代码",
    "个股名称",
    "所属板块",
    "区间涨幅原始值",
    "区间成交额原始值",
    "2分钟成交额原始值",
    "主力买入原始值",
    "主力卖出原始值",
    "区间主力净额原始值",
    "竞价金额原始值",
    "竞价净额原始值",
)
STOCK_TICK_COLUMNS = (
    "个股代码",
    "交易日",
    "时间",
    "价格原始值",
    "价格颜色代码",
    "成交量原始值",
    "原始字段4_JSON",
    "成交量颜色代码",
    "原始字段6_JSON",
    "成交金额原始值",
    "原始明细_JSON",
)
STOCK_DETAIL_KLINE_COLUMNS = (
    "采集时间", "个股代码", "数据来源命令", "周期代码", "行情日期", "时间",
    "开盘原始值", "收盘原始值", "最高原始值", "最低原始值", "成交量原始值",
    "成交额原始值", "换手率原始值", "K线附加指标原始值", "涨停原因", "涨停状态码",
    "原始K线字段_JSON",
)
def write_csv(path: Path, columns: Sequence[str], rows: Iterable[Mapping[str, Any]]) -> int:
    """Write a normalized UTF-8 BOM CSV and return its row count."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    count = 0
    with temporary.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=list(columns),
            extrasaction="ignore",
            lineterminator="\n",
        )
        writer.writeheader()
        for row in rows:
            writer.writerow({column: _csv_value(row.get(column, "")) for column in columns})
            count += 1
    temporary.replace(path)
    return count


def write_json(path: Path, payload: Mapping[str, Any]) -> None:
    """Atomically write a UTF-8 JSON manifest."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2, sort_keys=True)
        stream.write("\n")
    temporary.replace(path)


def read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"Expected a JSON object in {path}")
    return value


def _csv_value(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()

