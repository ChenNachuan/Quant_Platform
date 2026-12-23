"""Unit tests for Quant_cpp orderflow_engine pybind11 bridge & 16 L2 microstructure factors."""

from __future__ import annotations

import numpy as np
import pandas as pd

from data.orderflow_export import PY_EVENT_DTYPE, events_df_to_py_array
from factor_library.stock import (
    MICROSTRUCTURE_FACTOR_NAMES,
    L2ActiveBuyRatio,
    L2CancelRatio,
    L2Vpin,
    LobObiL1Mean,
    compute_daily_microstructure_from_events,
)


def _make_synthetic_events() -> pd.DataFrame:
    # Continuous trading starts at 09:30:00.000 -> 93_000_000 * 1e6 ns
    rows = []
    seq = 1
    oid = 100
    # Build two-sided book at 09:30:01..09:35:00 across 10 3s/1min buckets
    for minute in range(10):
        # keep valid HHMMSSmmm: 09:30:00 .. 09:39:00
        ts_base = (93_000_000 + minute * 100_000) * 1_000_000
        # Bid ADD larger than Ask ADD -> positive OBI (non-crossing prices)
        rows.append(
            (
                "000001.SZ",
                "2025-01-02",
                ts_base,
                seq,
                oid,
                100_000 + minute * 10,
                1000,
                1,
                1,
                0,
            )
        )
        seq += 1
        oid += 1
        ask_oid = oid
        rows.append(
            (
                "000001.SZ",
                "2025-01-02",
                ts_base + 500 * 1_000_000,
                seq,
                ask_oid,
                101_000 + minute * 10,
                400,
                1,
                -1,
                0,
            )
        )
        seq += 1
        oid += 1
        # Add + Cancel on ask side
        cancel_oid = oid
        rows.append(
            (
                "000001.SZ",
                "2025-01-02",
                ts_base + 1000 * 1_000_000,
                seq,
                cancel_oid,
                101_200 + minute * 10,
                200,
                1,
                -1,
                0,
            )
        )
        seq += 1
        oid += 1
        rows.append(
            (
                "000001.SZ",
                "2025-01-02",
                ts_base + 1500 * 1_000_000,
                seq,
                cancel_oid,
                101_200 + minute * 10,
                200,
                2,
                -1,
                0,
            )
        )
        seq += 1
        # Buyer-initiated EXECUTE against resting ask_oid
        rows.append(
            (
                "000001.SZ",
                "2025-01-02",
                ts_base + 2000 * 1_000_000,
                seq,
                ask_oid,
                101_000 + minute * 10,
                100,
                3,
                1,
                0,
            )
        )
        seq += 1
    df = pd.DataFrame(
        rows,
        columns=[
            "ticker",
            "trade_date",
            "timestamp",
            "seq",
            "order_id",
            "price",
            "volume",
            "event_type",
            "side",
            "quality_flag",
        ],
    )
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    return df


def test_py_event_array_alignment() -> None:
    df = _make_synthetic_events()
    arr = events_df_to_py_array(df)
    assert arr.dtype == PY_EVENT_DTYPE
    assert arr.dtype.itemsize == 48
    assert len(arr) == len(df)


def _make_synthetic_trades() -> pd.DataFrame:
    """Construct unique continuous-session trades matching _make_synthetic_events()."""
    rows = []
    for k in range(20):
        ts = (93_000_000 + (k // 2) * 100_000 + (k % 2) * 10_000 + 3_000) * 1_000_000
        rows.append(
            {
                "trade_date": pd.Timestamp("2025-01-02"),
                "ticker": "000001.SZ",
                "exchange_trade_key": str(k + 1),
                "timestamp": ts,
                "price": 100_100,
                "volume": 200,
                "aggressor_side": 1,
            }
        )
    return pd.DataFrame(rows)


def test_compute_16_microstructure_factors() -> None:
    df = _make_synthetic_events()
    trades = _make_synthetic_trades()
    out = compute_daily_microstructure_from_events(df, trades=trades)
    assert len(out) == 1
    for col in MICROSTRUCTURE_FACTOR_NAMES:
        assert col in out.columns

    row = out.iloc[0]
    assert row["lob_obi_l1_mean"] > 0.0
    assert abs(row["l2_cancel_ratio"] - (10 / 30)) < 1e-9
    assert abs(row["l2_active_buy_ratio"] - 1.0) < 1e-9
    assert row["l2_vpin"] > 0.0
    assert row["lob_rel_spread_mean"] > 0.0


def test_factor_abc_wrappers() -> None:
    df = _make_synthetic_events()
    trades = _make_synthetic_trades()
    for cls, expected_name, expected_deps in (
        (LobObiL1Mean, "lob_obi_l1_mean", ["cn_stock_orderflow_events"]),
        (L2CancelRatio, "l2_cancel_ratio", ["cn_stock_orderflow_events"]),
        (L2Vpin, "l2_vpin", ["cn_stock_orderflow_events", "cn_stock_orderflow_trades"]),
        (
            L2ActiveBuyRatio,
            "l2_active_buy_ratio",
            ["cn_stock_orderflow_events", "cn_stock_orderflow_trades"],
        ),
    ):
        fac = cls()
        assert fac.version == "2.0"
        assert fac.depends_on() == expected_deps
        res = fac.compute(
            {"cn_stock_orderflow_events": df, "cn_stock_orderflow_trades": trades}
        )
        assert list(res.columns) == ["date", "ticker", expected_name]
        assert len(res) == 1
        assert np.isfinite(res[expected_name].iloc[0])
