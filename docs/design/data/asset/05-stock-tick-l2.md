# 05. 股票逐笔成交、十档 L2 盘口与订单流事件（4 张）

> 所属目录：[docs/design/data/asset/](README.md) · Schema 源码：[data/storage_schema.py](../../../../data/storage_schema.py)
>
> 说明：分钟、逐笔与快照表均不冗余存储日级 `adjfactor`（读时从 `cn_stock_bars_daily` join）。

---

## 1. `cn_stock_tick`（股票逐笔成交）

- **路径**：`asset/cn_stock_tick/{date}.parquet`（按日）
- **family**：`stock` · **主键**：`[ticker, trade_date, seq]`
- **数据源优先级**：`qdc` → `amazingdata`
- **交叉比对数值列**：`price`, `volume`, `amount`

| 列名 | 类型 | 可空 | 约束 / 说明 |
|---|---|---:|---|
| `ticker` | `str` | N | `validate_stock_ticker` |
| `trade_date` | `pa.Date` | N | 交易日期 |
| `datetime` | `pa.DateTime` | N | 逐笔时间戳（无时区北京时间） |
| `seq` | `int` | N | `>= 0`（交易所逐笔序号） |
| `price` | `float` | N | `> 0`（成交价） |
| `volume` | `int` | N | `>= 0`（成交股数，已按股落盘） |
| `amount` | `float` | N | `>= 0`（成交额，元） |
| `bs_flag` | `str` | N | `isin(["B", "S", "N", "A"])`（主动买/卖/中性/竞价） |
| `quality_flag` | `int` | N | `0 <= x < 32` |

---

## 2. `cn_stock_tick_l2`（股票十档 Level-2 快照，49 列）

- **路径**：`asset/cn_stock_tick_l2/{date}.parquet`（按日）
- **family**：`stock` · **主键**：`[ticker, trade_date, seq]`
- **数据源优先级**：`qdc` → `amazingdata`
- **交叉比对数值列**：`last_price`, `volume`, `amount`

| 列名 | 类型 | 可空 | 约束 / 说明 |
|---|---|---:|---|
| `ticker` | `str` | N | `validate_stock_ticker` |
| `trade_date` | `pa.Date` | N | 交易日期 |
| `datetime` | `pa.DateTime` | N | 快照时间戳（无时区北京时间） |
| `seq` | `int` | N | `>= 0`（快照序号） |
| `last_price` | `float` | N | `> 0`（最新成交价） |
| `volume` | `int` | N | `>= 0`（当日累计成交股数） |
| `amount` | `float` | N | `>= 0`（当日累计成交额，元） |
| `num_trades` | `float` | Y | `>= 0`（累计成交笔数，可空整型约定 `float`） |
| `bid_price_1` .. `bid_price_10` | `float` (×10) | N | `>= 0`（买一到买十价） |
| `bid_volume_1` .. `bid_volume_10` | `int` (×10) | N | `>= 0`（买一到买十量，股） |
| `ask_price_1` .. `ask_price_10` | `float` (×10) | N | `>= 0`（卖一到卖十价） |
| `ask_volume_1` .. `ask_volume_10` | `int` (×10) | N | `>= 0`（卖一到卖十量，股） |
| `quality_flag` | `int` | N | `0 <= x < 32` |

---

## 3. `cn_stock_orderflow_events`（订单流标准化逐笔事件，10 列）

- **路径**：`asset/cn_stock_orderflow_events/{date}.parquet`（按日，每只标的独立 Row Group，按 `(ticker, seq)` 排序）
- **family**：`stock` · **主键**：`[ticker, trade_date, seq, order_id, event_type, side]`
- **数据源优先级**：`qdc`
- **用途**：对接 `Quant_cpp/libs/orderflow_engine`（字段与 `Event` / `BinaryEventRecord` 一一对应，定点整数零精度损失）

| 列名 | 类型 | 可空 | 约束 / 说明 |
|---|---|---:|---|
| `ticker` | `str` | N | `validate_equity_ticker`（兼容股票与 ETF） |
| `trade_date` | `pa.Date` | N | 交易日期 |
| `timestamp` | `int` | N | `>= 0`（`HHMMSSmmm × 10^6` 纳秒整型） |
| `seq` | `int` | N | `>= 0`（交易所全局 `ApplSeqNum`） |
| `order_id` | `int` | N | `>= 0`（作用委托号） |
| `price` | `int` | N | `>= 0`（万分之一元定点整数，撤单为 `0`） |
| `volume` | `int` | N | `> 0`（股数） |
| `event_type` | `int` | N | `isin([1, 2, 3, 4])`（`1=ADD, 2=CANCEL, 3=EXECUTE, 4=MODIFY`） |
| `side` | `int` | N | `isin([-1, 0, 1])`（`1=BUY, -1=SELL, 0=UNKNOWN`） |
| `quality_flag` | `int` | N | `0 <= x < 32` |

---

## 4. `cn_stock_orderflow_snapshots`（订单流对拍十档定点快照，45 列）

- **路径**：`asset/cn_stock_orderflow_snapshots/{date}.parquet`（按日，每只标的独立 Row Group）
- **family**：`stock` · **主键**：`[ticker, trade_date, timestamp]`
- **数据源优先级**：`qdc`
- **用途**：`orderflow_engine` 重建订单簿的十档盘口黄金对拍基准（万分之一元定点整数）

| 列名 | 类型 | 可空 | 约束 / 说明 |
|---|---|---:|---|
| `ticker` | `str` | N | `validate_equity_ticker` |
| `trade_date` | `pa.Date` | N | 交易日期 |
| `timestamp` | `int` | N | `>= 0`（`HHMMSSmmm × 10^6` 纳秒整型） |
| `last_price` | `int` | N | `>= 0`（万分之一元定点整数） |
| `bid_price_1` .. `bid_price_10` | `int` (×10) | N | `>= 0`（买一到买十价，万分之一元） |
| `bid_volume_1` .. `bid_volume_10` | `int` (×10) | N | `>= 0`（买一到买十量，股） |
| `ask_price_1` .. `ask_price_10` | `int` (×10) | N | `>= 0`（卖一到卖十价，万分之一元） |
| `ask_volume_1` .. `ask_volume_10` | `int` (×10) | N | `>= 0`（卖一到卖十量，股） |
| `quality_flag` | `int` | N | `0 <= x < 32` |
