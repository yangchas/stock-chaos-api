# 个股历史分笔接口

本文列出请求入口、必要参数和返回格式。完整字段定义见 `src/kaipanla_plate/openapi/kaipanla-ticks.openapi.yaml`。

## 接口

| 数据 | URL | 表单字段 | 说明 |
|---|---|---|---|
| 历史分笔 | `https://apphis.kaipanla.com/w1/api/index.php` | `c=StockL2History`、`a=GetStockFenBi2`、`StockID`、`Day` | 按个股和交易日请求当天明细 |
| 当前首屏 | `https://apphq.kaipanla.com/w1/api/index.php` | `c=StockL2Data`、`a=GetStockFenBi2`、`StockID`、`st` | 返回当前明细的一页 |
| 当前分页 | 同上 | 增加 `Index`、`Type` | 返回指定分页 |

请求为 `application/x-www-form-urlencoded`。客户端会补充公共表单字段并限制 HTTP 请求频率，默认请求开始间隔为 1 秒。

历史查询不接收服务器端的时间区间。提供 `start_time` 和 `end_time` 时，先取得当日响应，再在本地过滤。起点包含，终点不包含；例如 `09:15`–`09:45` 表示 `09:15:00 <= time < 09:45:00`。日期必填，支持 `YYYYMMDD` 和 `YYYY-MM-DD`。

## Python 调用

```python
from kaipanla_plate import (
    KaipanlaClient,
    fetch_historical_stock_ticks,
    fetch_stock_tick_page,
)

client = KaipanlaClient(interval=1.0, timeout=30.0, retries=4)
history = fetch_historical_stock_ticks(
    client, "600000", "20261127", start_time="09:15", end_time="09:45"
)
page = fetch_stock_tick_page(client, "600000", index=-1, count=25)
```

`fetch_historical_stock_ticks()` 返回：

| 字段 | 类型 | 含义 |
|---|---|---|
| `stock_id` | `str` | 个股代码 |
| `day` | `str` | 交易日 |
| `total_count` | `int` | 服务端总数 |
| `received_count` | `int` | 收到的明细行数 |
| `invalid_row_count` | `int` | 格式不完整而跳过的行数 |
| `filtered_count` | `int` | 时间过滤后的行数 |
| `start_time_inclusive` | `str \| None` | 包含起点 |
| `end_time_exclusive` | `str \| None` | 不包含终点 |
| `items` | `list[dict]` | 标准化明细 |

原始 JSON 的常见字段为 `errcode`、`Day`、`Count`、`total`、`ttag`、`fb`。非零 `errcode` 会抛出 `APIResponseError`；格式不完整的响应会抛出 `RuntimeError`。

## 明细字段

CSV 按以下顺序输出，数值保持接口原始值，不做单位换算：

| CSV 列 | 响应位置 | 含义 |
|---|---:|---|
| `个股代码` | 参数 | 个股代码 |
| `交易日` | `Day` | 交易日 |
| `时间` | `fb[n][0]` | 明细时间 |
| `价格原始值` | `fb[n][1]` | 价格值 |
| `价格颜色代码` | `fb[n][2]` | 价格颜色 |
| `成交量原始值` | `fb[n][3]` | 成交量值 |
| `原始字段4_JSON` | `fb[n][4]` | 未映射字段 |
| `成交量颜色代码` | `fb[n][5]` | 成交量颜色 |
| `原始字段6_JSON` | `fb[n][6]` | 未映射字段 |
| `成交金额原始值` | `fb[n][7]` | 成交金额值 |
| `原始明细_JSON` | 整行 | 原始记录 |

`fetch_stock_tick_page()` 默认 `index=-1` 请求首屏，`count=25`；后续页传入 `index`，并可指定 `tick_type`。`normalize_stock_tick_payload()` 可对已有 JSON 进行同格式标准化和时间过滤，不发起网络请求。

```powershell
kaipanla-sync stock-tick-history 600000 --tick-date 20261127 `
  --tick-start-time 09:15 --tick-end-time 09:45
kaipanla-sync stock-tick-page 600000 --tick-index 25 --tick-count 25 --tick-type 2
```
