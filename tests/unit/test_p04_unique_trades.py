"""P04 counterexample tests: unique trades separation, VPIN bucket splitting, and v2 isolation."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from data.orderflow_constants import (
    EVENT_ADD,
    EVENT_EXECUTE,
    NS_PER_MS,
    SIDE_BUY,
    SIDE_SELL,
    SIDE_UNKNOWN,
)


def test_one_trade_updating_two_orders_counts_volume_once() -> None:
    """A single 100-share trade updating both bid & ask orders must have unique volume=100, not 200."""
    from data.orderflow_cleaner import clean_unique_trades_szse

    orders_raw = pd.DataFrame(
        {
            "时间": [93001000, 93002000],
            "委托编号": [101, 102],
            "委托价格": [100000, 100000],
            "委托数量": [300, 200],
            "委托代码": ["B", "S"],
            "委托类型": ["2", "2"],
        }
    )
    trades_raw = pd.DataFrame(
        {
            "时间": [93003000, 93004000],
            "成交编号": [1001, 1002],
            "成交代码": ["0", "C"],  # 1 exec (100 shares) + 1 cancel (100 shares)
            "成交价格": [100000, 0],
            "成交数量": [100, 100],
            "叫买序号": [101, 0],
            "叫卖序号": [102, 102],
        }
    )
    trades = clean_unique_trades_szse(
        orders_raw,
        trades_raw,
        trade_date=pd.Timestamp("2025-01-02").date(),
        ticker="000001.SZ",
    )
    # Cancel contributes 0; single 100-share execution counted once (volume=100, NOT 200)
    assert len(trades) == 1
    assert int(trades["volume"].sum()) == 100
    assert trades.iloc[0]["aggressor_side"] == SIDE_SELL  # ask_seq 102 > bid_seq 101


def test_unknown_direction_not_defaulted_to_sell_and_cross_channel_seq() -> None:
    from data.orderflow_cleaner import clean_unique_trades_sse

    orders_raw = pd.DataFrame(
        {
            "时间": [93001000, 93002000],
            "委托编号": [1, 2],
            "委托价格": [100000, 100000],
            "委托数量": [200, 200],
            "委托代码": ["B", "S"],
            "委托类型": ["A", "A"],
        }
    )
    trades_raw = pd.DataFrame(
        {
            "时间": [93003000, 93003500],
            "频道代码": [1, 2],
            "成交编号": [500, 500],  # same trade_seq across two channels!
            "成交价格": [100000, 100000],
            "成交数量": [100, 50],
            "买方订单号": [1, 1],
            "卖方订单号": [2, 2],
            "BS标志": ["N", "B"],  # N = unknown direction, must remain SIDE_UNKNOWN (0)
        }
    )
    trades = clean_unique_trades_sse(
        orders_raw,
        trades_raw,
        trade_date=pd.Timestamp("2025-01-02").date(),
        ticker="600000.SH",
    )
    assert len(trades) == 2  # cross-channel same seq must NOT be dropped!
    assert int(trades["volume"].sum()) == 150
    assert trades.iloc[0]["aggressor_side"] == SIDE_UNKNOWN
    assert trades.iloc[1]["aggressor_side"] == SIDE_BUY


def test_vpin_cross_bucket_splitting() -> None:
    """120 buy + 80 sell with bucket_size=100:
    Bucket 1: 100 buy, 0 sell -> |100 - 0| / 100 = 1.0
    Bucket 2: 20 buy, 80 sell -> |20 - 80| / 100 = 0.6
    Mean VPIN = 0.8 (without splitting, both land in bucket 1 -> 0.2).
    """
    from factor_library.stock.orderflow_microstructure import _compute_vpin

    vol = np.array([120.0, 80.0])
    side = np.array([SIDE_BUY, SIDE_SELL])
    vpin = _compute_vpin(vol, side, n_buckets=2)
    assert vpin == pytest.approx(0.8)


def test_v2_microstructure_rejects_or_marks_missing_when_unique_trades_absent() -> None:
    from factor_library.stock.orderflow_microstructure import (
        MICROSTRUCTURE_FACTOR_VERSION,
        compute_ticker_day_microstructure,
    )

    assert MICROSTRUCTURE_FACTOR_VERSION == "2.0"

    # Minimal synthetic continuous-session events
    ts = np.array([93_001_000 * NS_PER_MS, 93_002_000 * NS_PER_MS], dtype=np.int64)
    seq = np.array([1, 2], dtype=np.int64)
    oid = np.array([101, 102], dtype=np.int64)
    px = np.array([100_000, 100_000], dtype=np.int64)
    vol = np.array([100, 100], dtype=np.int64)
    ev = np.array([EVENT_ADD, EVENT_EXECUTE], dtype=np.int64)
    sd = np.array([SIDE_BUY, SIDE_BUY], dtype=np.int64)

    with pytest.raises(ValueError, match="unique trades"):
        compute_ticker_day_microstructure(ts, seq, oid, px, vol, ev, sd)

    res_missing = compute_ticker_day_microstructure(
        ts, seq, oid, px, vol, ev, sd, on_missing_trades="nan"
    )
    assert np.isnan(res_missing["l2_active_buy_ratio"])
    assert np.isnan(res_missing["l2_vpin"])
