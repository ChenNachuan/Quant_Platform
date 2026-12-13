"""Unit tests for the 16 Polars AMQI slow/medium-frequency stock factors."""

from __future__ import annotations

import numpy as np
import pandas as pd

from factor_library.stock import (
    AMQI_SLOW_FACTOR_NAMES,
    Beta120d,
    EpChange60d,
    Momentum12mSkip,
    SpTtm,
    compute_amqi_slow_factors_polars,
)


def _make_synthetic_daily(
    n_days: int = 300,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    dates = pd.bdate_range("2024-01-01", periods=n_days)
    rng = np.random.default_rng(7)
    mkt_ret = rng.normal(0.0003, 0.01, size=n_days)
    mkt_close = 3000.0 * np.cumprod(1.0 + mkt_ret)
    idx_df = pd.DataFrame({"ticker": "000300.SH", "date": dates, "close": mkt_close})

    bar_rows = []
    fund_rows = []
    for ticker, beta_true in (("000001.SZ", 1.2), ("000002.SZ", 0.7)):
        r = beta_true * mkt_ret + rng.normal(0.0, 0.008, size=n_days)
        c = 10.0 * np.cumprod(1.0 + r)
        for i, dt in enumerate(dates):
            bar_rows.append(
                {
                    "date": dt,
                    "ticker": ticker,
                    "close": float(c[i]),
                    "amount": float(1e8 + i * 1e4),
                    "adjfactor": 1.0,
                    "turnover": 0.02 + 0.005 * (i % 5),
                }
            )
            fund_rows.append(
                {
                    "date": dt,
                    "ticker": ticker,
                    "ps_ttm": 2.0 + 0.001 * i,
                    "pe_lyr": 15.0,
                    "pe_ttm": 12.0 + 0.01 * i,
                    "pb": 1.5,
                    "float_market_cap": 1e10,
                }
            )
    return pd.DataFrame(bar_rows), pd.DataFrame(fund_rows), idx_df


def test_amqi_slow_factors_polars_and_no_lookahead() -> None:
    bars, fund, idx = _make_synthetic_daily(300)
    out = compute_amqi_slow_factors_polars(bars, fund, idx).collect().to_pandas()
    assert len(out) == 600
    for col in AMQI_SLOW_FACTOR_NAMES:
        assert col in out.columns

    last = out.loc[out["date"] == out["date"].max()].set_index("ticker")
    assert np.isfinite(last.loc["000001.SZ", "momentum_12m_skip"])
    assert 0.0 < last.loc["000001.SZ", "max_price_52w_ratio"] <= 1.0 + 1e-12
    assert last.loc["000001.SZ", "beta_120d"] > last.loc["000002.SZ", "beta_120d"]
    assert last.loc["000001.SZ", "cvar_60d"] < 0.0

    # No-lookahead check: perturb future final row, earlier day must remain identical
    bars_fut = bars.copy()
    bars_fut.loc[bars_fut["date"] == bars_fut["date"].max(), "close"] *= 5.0
    out_fut = (
        compute_amqi_slow_factors_polars(bars_fut, fund, idx).collect().to_pandas()
    )
    mid_date = sorted(out["date"].unique())[280]
    s1 = out.loc[out["date"] == mid_date, list(AMQI_SLOW_FACTOR_NAMES)].reset_index(
        drop=True
    )
    s2 = out_fut.loc[
        out_fut["date"] == mid_date, list(AMQI_SLOW_FACTOR_NAMES)
    ].reset_index(drop=True)
    pd.testing.assert_frame_equal(s1, s2)


def test_amqi_factor_abc_wrappers() -> None:
    bars, fund, idx = _make_synthetic_daily(300)
    data = {
        "cn_stock_bars_daily": bars,
        "cn_stock_fundamental": fund,
        "cn_stock_index_bars_daily": idx,
    }
    for cls, name in (
        (SpTtm, "sp_ttm"),
        (EpChange60d, "ep_change_60d"),
        (Momentum12mSkip, "momentum_12m_skip"),
        (Beta120d, "beta_120d"),
    ):
        fac = cls()
        res = fac.compute(data)
        assert list(res.columns) == ["date", "ticker", name]
        assert res[name].notna().any()
