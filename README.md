# A 股行情数据接口

本项目提供 Python 接口，用于读取行情列表、板块数据、个股详情和历史明细，并可订阅实时列表。以下说明聚焦请求方式、参数和返回结果。

当前版本：`0.7.0`；Python 3.10 及以上。

## 安装

```powershell
python -m pip install -e .
# 需要保存订阅结果时安装文件采集命令
python -m pip install -e apps
```

## 接口能力

| 数据 | 调用入口 | 返回内容 |
|---|---|---|
| 板块目录与成分 | `KaipanlaClient.fetch_boards()`、`fetch_board_members()` | 板块代码/名称、层级及成分股列表 |
| 个股筛选列表 | `realtime-stocks`、`realtime-watch` | 按筛选和排序条件变化的 Top 列表；同一股票可能出现在多个视图 |
| 竞价与涨停梯队 | `auction-watch`、`limit-up-watch` | 竞价列表、涨停/未封板梯队和名次更新 |
| 个股重点监控 | `get_key_monitoring_stocks()`、`get_historical_key_monitoring_stocks(target_date)` | 当前或指定日期的重点监控列表，保留 `Time`、`List`、`ttag` 等接口字段 |
| 龙虎榜 | `get_historical_dragon_tiger_summary(target_date)` | 指定交易日的股票、机构、营业部席位三栏；也可单独调用各栏接口 |
| 单股行情详情 | `stock-detail` | 报价、板块、资金、五档、分时及 K 线数据 |
| 历史区间个股列表 | `fetch_historical_stock_list_page()`、`auction-history` | 分页个股列表及成交、资金等区间指标 |
| 个股分笔 | `fetch_historical_stock_ticks()`、`fetch_stock_tick_page()` | 指定交易日的明细行；支持时间筛选和分页 |
| 扩展市场数据 | `KaipanlaMarketDataClient` | 板块排行/分钟数据、个股指标、市场统计和龙虎榜等 JSON 对象 |

## Python 调用

```python
from kaipanla_plate import KaipanlaClient, KaipanlaMarketDataClient

client = KaipanlaClient(interval=1.25, timeout=30, retries=2)
boards = client.fetch_boards()

market = KaipanlaMarketDataClient(client)
ranking = market.get_plate_ranking(page_size=30)
history = market.get_historical_stock(
    "2026-11-27", start_time="09:25", end_time="09:30", page_size=100
)
dragon_tiger = market.get_historical_dragon_tiger_list("2026-11-27")
dragon_tiger_day = market.get_historical_dragon_tiger_summary("2026-11-27")
monitored_today = market.get_key_monitoring_stocks()
monitored_history = market.get_historical_key_monitoring_stocks("2026-11-27")
```

`fetch_boards()` 返回 `[{"板块代码": str, "板块名称": str}, ...]`。扩展 HTTP 方法返回 JSON 映射，错误码非零时抛出 `APIResponseError`。HTTP 请求开始间隔至少为 1 秒。

历史龙虎榜方法的 `target_date` 接受 `YYYY-MM-DD`、`YYYYMMDD` 或 `date`/`datetime`。`get_historical_dragon_tiger_summary()` 返回 `date`、`stocks`、`institutions`、`business_seats` 四个字段；后三项保留对应接口的原始 JSON。股票栏通常为 `list`（如 `ID`、`Name`、`IncreaseAmount`、`BuyIn`、`JoinNum`、`Turnover`），机构栏为 `List`，营业部席位栏为 `list`（如 `ID`、`Name`、`Buy`、`Sell`、`JoinNum`）。营业部席位列表是当日席位汇总，不会自动关联到每只股票。

需要单独读取时，可调用 `get_historical_dragon_tiger_list(target_date)`、`get_historical_dragon_tiger_institutions(target_date)` 或 `get_historical_dragon_tiger_businesses(target_date, page_size=100, page_index=0, business_type=1)`。席位接口返回中的字段由服务端决定；实测 2026-11-27 返回 219 条，`Index=0` 和 `Index=100` 得到相同列表，因此目前不能依赖该接口的分页参数切分结果。

## 实时订阅

```python
from kaipanla_plate import SubscriptionPlan, SubscriptionService

plan = SubscriptionPlan.from_mapping({
    "schema_version": "1.0",
    "max_active_feeds": 8,
    "max_total_rows": 500,
    "subscriptions": [
        {"feed_type": "realtime_stocks", "name": "主力净额前100",
         "params": {"quota_type": 1, "sort_type": 1, "count": 100}},
        {"feed_type": "auction", "name": "竞价前100",
         "params": {"order_type": 18, "count": 100}},
    ],
})
service = SubscriptionService(plan, session_duration_seconds=21600)
service.start()
try:
    for message in service.iter_events():
        consume(message.to_dict())
finally:
    service.stop()
```

默认最多 16 路活动订阅、500 个列表请求行槽位。消息字段包括 feed 标识、消息类型、序号、时间、状态和数据。列表返回完整快照及增量，`sequence` 按 feed 递增；详情返回按数据类型区分的更新。Top 列表随筛选结果变化，监听期间出现过的股票数可能超过当前列表行数。

## 命令行

```powershell
kaipanla-sync boards
kaipanla-sync memberships
kaipanla-sync stock-boards 600000
kaipanla-sync realtime-stocks --count 100 --duration 60
kaipanla-sync realtime-watch --duration 21600
kaipanla-sync auction-watch --count 30 --duration 21600
kaipanla-sync limit-up-watch --duration 21600
kaipanla-sync stock-detail 600000 --duration 21600
kaipanla-sync auction-history --days 30 --range-start 0925 --range-end 0930
kaipanla-sync stock-tick-history 600000 --tick-date 20261127 `
  --tick-start-time 09:15 --tick-end-time 09:45
```

完整参数可运行 `kaipanla-sync --help` 查看。

## 返回与文件格式

- HTTP 原始响应为 JSON；常见字段包括 `errcode`、`list`、`Count`、`Day` 和 `fb`，具体字段取决于接口。
- 实时消息字段包括 `schema_version`、`feed_id`、`feed_type`、`kind`、`sequence`、`received_at`、`source_time`、`state` 和 `payload`。
- CSV 使用 UTF-8 BOM 和表头；股票及板块代码按字符串保存，保留前导零。
- 文件采集命令输出当前 JSON 快照和追加式 JSONL 事件；可用 `--output-dir` 设置目录。

分笔接口的请求字段、分页参数和返回列见[分笔接口说明](docs/tick-api.md)。接口规范文件位于 `src/kaipanla_plate/openapi/`，涵盖 HTTP、历史列表、订阅、市场数据和分笔查询。
