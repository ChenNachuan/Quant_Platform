"""Unit tests for data.orderflow_cleaner and data.orderflow_export."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from data.orderflow_cleaner import (
    EVENT_ADD,
    EVENT_CANCEL,
    EVENT_EXECUTE,
    SIDE_BUY,
    SIDE_SELL,
    clean_ticker_frames,
    resolve_market_key,
)
from data.orderflow_export import BINARY_EVENT_DTYPE, events_df_to_binary_array
from data.storage_schema import SCHEMA

D = date(2025, 1, 2)


def _make_snapshots_raw(rows: list[dict[str, str]]) -> pd.DataFrame:
    cols = ["时间", "成交价"]
    for lvl in range(1, 11):
        cols.extend([f"申买价{lvl}", f"申买量{lvl}", f"申卖价{lvl}", f"申卖量{lvl}"])
    normalized = []
    for r in rows:
        item = {c: "0" for c in cols}
        item.update(r)
        normalized.append(item)
    return pd.DataFrame(normalized, columns=cols)


class TestMarketResolution:
    def test_resolve_sze_and_sse(self):
        assert resolve_market_key("000001.SZ") == "cn_stock_sze"
        assert resolve_market_key("159915.SZ") == "cn_stock_sze"
        assert resolve_market_key("600519.SH") == "cn_stock_sse"

    def test_reject_unknown_exchange(self):
        with pytest.raises(ValueError, match="Unsupported ticker exchange"):
            resolve_market_key("920001.BJ")


class TestSzeCleaner:
    def test_limit_best_market_cancel_and_execute_split(self):
        snaps_raw = _make_snapshots_raw(
            [
                {
                    "时间": "093000000",
                    "成交价": "105300",
                    "申买价1": "105200",
                    "申买量1": "500",
                    "申卖价1": "105400",
                    "申卖量1": "400",
                },
                {
                    "时间": "093003000",
                    "成交价": "105400",
                    "申买价1": "105300",
                    "申买量1": "600",
                    "申卖价1": "105500",
                    "申卖量1": "300",
                },
            ]
        )

        orders_raw = pd.DataFrame(
            [
                # 常规买限价单
                {
                    "时间": "093001000",
                    "交易所委托号": "100",
                    "委托类型": "0",
                    "委托代码": "B",
                    "委托价格": "105200",
                    "委托数量": "300",
                },
                # 常规卖限价单
                {
                    "时间": "093001100",
                    "交易所委托号": "101",
                    "委托类型": "0",
                    "委托代码": "S",
                    "委托价格": "105400",
                    "委托数量": "200",
                },
                # 本方最优买单 'U' -> 应取 093000000 快照的 申买价1 = 105200
                {
                    "时间": "093002000",
                    "交易所委托号": "102",
                    "委托类型": "U",
                    "委托代码": "B",
                    "委托价格": "0",
                    "委托数量": "100",
                },
                # 市价单 '1' -> 应被跳过并计入 dropped_market_orders
                {
                    "时间": "093002500",
                    "交易所委托号": "103",
                    "委托类型": "1",
                    "委托代码": "S",
                    "委托价格": "0",
                    "委托数量": "100",
                },
            ]
        )

        trades_raw = pd.DataFrame(
            [
                # 真成交 '0' -> 拆为 BUY(100) + SELL(101) 两条 EXECUTE
                {
                    "时间": "093002800",
                    "成交编号": "104",
                    "成交代码": "0",
                    "成交价格": "105400",
                    "成交数量": "100",
                    "叫卖序号": "101",
                    "叫买序号": "100",
                },
                # 深市撤单 'C' -> 仅叫买序号非零，生成 BUY CANCEL
                {
                    "时间": "093002900",
                    "成交编号": "105",
                    "成交代码": "C",
                    "成交价格": "0",
                    "成交数量": "200",
                    "叫卖序号": "0",
                    "叫买序号": "100",
                },
            ]
        )

        ev_df, sn_df, stats = clean_ticker_frames(
            orders_raw, trades_raw, snaps_raw, ticker="000001.SZ", trade_date=D
        )

        # 通过 Pandera 规范 Schema 校验
        SCHEMA["cn_stock_orderflow_events"].validate(ev_df)
        SCHEMA["cn_stock_orderflow_snapshots"].validate(sn_df)

        assert stats.converted_best_price_orders == 1
        assert stats.dropped_best_price_empty == 0
        assert stats.dropped_market_orders == 1
        assert len(ev_df) == 6  # 3 ADD + 2 EXECUTE + 1 CANCEL

        # 验证 seq 单调非减与事件序列精确匹配
        assert list(ev_df["seq"]) == [100, 101, 102, 104, 104, 105]
        assert list(ev_df["event_type"]) == [
            EVENT_ADD,
            EVENT_ADD,
            EVENT_ADD,
            EVENT_EXECUTE,
            EVENT_EXECUTE,
            EVENT_CANCEL,
        ]
        assert list(ev_df["order_id"]) == [100, 101, 102, 100, 101, 100]
        assert list(ev_df["side"]) == [
            SIDE_BUY,
            SIDE_SELL,
            SIDE_BUY,
            SIDE_BUY,
            SIDE_SELL,
            SIDE_BUY,
        ]
        # 验证 'U' 委托价格被正确补全为 105200
        assert int(ev_df.loc[2, "price"]) == 105200
        # 验证撤单价格为 0
        assert int(ev_df.loc[5, "price"]) == 0


class TestSseCleaner:
    def test_sse_add_cancel_status_and_chronological_merge(self):
        snaps_raw = _make_snapshots_raw([{"时间": "093000000", "成交价": "103000"}])
        orders_raw = pd.DataFrame(
            [
                {
                    "时间": "091500040",
                    "交易所委托号": "975",
                    "委托类型": "A",
                    "委托代码": "B",
                    "委托价格": "103000",
                    "委托数量": "500",
                },
                {
                    "时间": "091500100",
                    "交易所委托号": "980",
                    "委托类型": "A",
                    "委托代码": "S",
                    "委托价格": "103000",
                    "委托数量": "200",
                },
                # 状态变更 'S' -> 忽略
                {
                    "时间": "092501050",
                    "交易所委托号": "0",
                    "委托类型": "S",
                    "委托代码": "O",
                    "委托价格": "0",
                    "委托数量": "0",
                },
                # 沪市撤单 'D' -> 复用原委托号 975
                {
                    "时间": "093001000",
                    "交易所委托号": "975",
                    "委托类型": "D",
                    "委托代码": "B",
                    "委托价格": "103000",
                    "委托数量": "300",
                },
            ]
        )
        trades_raw = pd.DataFrame(
            [
                # 沪市集合竞价成交 (< 09:30)：双边均扣减
                {
                    "时间": "092500930",
                    "成交编号": "50",
                    "成交代码": "",
                    "BS标志": "B",
                    "成交价格": "103000",
                    "成交数量": "200",
                    "叫卖序号": "980",
                    "叫买序号": "975",
                },
                # 沪市连续竞价成交 (>= 09:30)：BS='S' 仅扣被动买方 (975)，不扣主动卖方 (999999)
                {
                    "时间": "093000500",
                    "成交编号": "51",
                    "成交代码": "",
                    "BS标志": "S",
                    "成交价格": "103000",
                    "成交数量": "100",
                    "叫卖序号": "999999",
                    "叫买序号": "975",
                },
            ]
        )

        ev_df, sn_df, stats = clean_ticker_frames(
            orders_raw, trades_raw, snaps_raw, ticker="600000.SH", trade_date=D
        )
        SCHEMA["cn_stock_orderflow_events"].validate(ev_df)
        SCHEMA["cn_stock_orderflow_snapshots"].validate(sn_df)

        assert stats.dropped_status_records == 1
        assert (
            len(ev_df) == 6
        )  # 2 ADD + 2 auction EXECUTE + 1 continuous passive EXECUTE + 1 CANCEL
        # 时间戳必须单调非减，成交排在 09:25 而不是因为成交编号 50 排在 09:15 之前
        assert ev_df["timestamp"].is_monotonic_increasing
        assert list(ev_df["event_type"]) == [
            EVENT_ADD,
            EVENT_ADD,
            EVENT_EXECUTE,
            EVENT_EXECUTE,
            EVENT_EXECUTE,
            EVENT_CANCEL,
        ]
        # 合成 seq 严格递增 1..6
        assert list(ev_df["seq"]) == [1, 2, 3, 4, 5, 6]
        assert int(ev_df.loc[4, "order_id"]) == 975
        assert int(ev_df.loc[5, "order_id"]) == 975


class TestBinaryExport:
    def test_binary_event_record_48_bytes_roundtrip(self):
        df = pd.DataFrame(
            [
                {
                    "ticker": "000001.SZ",
                    "trade_date": D,
                    "timestamp": 93_000_000_000_000,
                    "seq": 100,
                    "order_id": 100,
                    "price": 105_200,
                    "volume": 300,
                    "event_type": EVENT_ADD,
                    "side": SIDE_BUY,
                    "quality_flag": 0,
                },
                {
                    "ticker": "000001.SZ",
                    "trade_date": D,
                    "timestamp": 93_001_000_000_000,
                    "seq": 101,
                    "order_id": 100,
                    "price": 0,
                    "volume": 300,
                    "event_type": EVENT_CANCEL,
                    "side": SIDE_SELL,
                    "quality_flag": 0,
                },
            ]
        )
        arr = events_df_to_binary_array(df)
        raw = arr.tobytes()
        assert len(raw) == 48 * 2

        loaded = np.frombuffer(raw, dtype=BINARY_EVENT_DTYPE)
        assert int(loaded[0]["timestamp"]) == 93_000_000_000_000
        assert int(loaded[0]["price"]) == 105_200
        assert int(loaded[0]["type"]) == EVENT_ADD
        assert int(loaded[0]["side"]) == SIDE_BUY
        assert int(loaded[1]["type"]) == EVENT_CANCEL
        assert int(loaded[1]["side"]) == SIDE_SELL
