"""Unit tests for research.backtest_metrics."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from research.backtest_metrics import (
    compute_ic_decay,
    compute_style_alpha,
    deflated_sharpe_ratio,
    evaluate_buffered_portfolio,
    price_return_path,
)


def test_price_return_path_distinguishes_open_and_close_conventions() -> None:
    dates = pd.date_range("2024-01-02", periods=4, freq="B")
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 4,
            "open": [10.0, 10.0, 12.0, 12.0],
            "close": [10.0, 11.0, 11.0, 11.0],
        }
    )
    results = [{"date": dates[0], "weights": {"000001.SZ": 1.0}}]
    open_path = price_return_path(
        results, bars, [d.date() for d in dates], price_convention="open"
    )
    close_path = price_return_path(
        results, bars, [d.date() for d in dates], price_convention="close"
    )
    # Open convention realizes day1_open (10) -> day2_open (12) = +20% on step 1.
    assert open_path.iloc[1] == pytest.approx(1.2)
    # Close convention realizes day0_close (10) -> day1_close (11) = +10% on step 1.
    assert close_path.iloc[1] == pytest.approx(1.1)


def test_buffered_portfolio_dampening_and_holding_stats() -> None:
    rows = []
    for day_number, day in enumerate(pd.date_range("2024-01-02", periods=10, freq="B")):
        for number in range(100):
            score = float(number if day_number % 2 == 0 else 99 - number)
            rows.append((day, f"{number:06d}.SZ", score, 0.001))
    frame = pd.DataFrame(rows, columns=["date", "ticker", "score", "target"])

    daily_buf = evaluate_buffered_portfolio(
        frame[["date", "ticker", "score"]],
        frame[["date", "ticker", "target"]],
        top_k=20,
        buffer_k=40,
        rebalance_freq="daily",
    )
    weekly_damp = evaluate_buffered_portfolio(
        frame[["date", "ticker", "score"]],
        frame[["date", "ticker", "target"]],
        top_k=20,
        buffer_k=40,
        rebalance_freq="weekly",
        min_holding_days=3,
        no_trade_band=0.1,
    )
    assert weekly_damp["mean_one_way_turnover"] < daily_buf["mean_one_way_turnover"]
    assert weekly_damp["avg_holding_days"] >= daily_buf["avg_holding_days"]


def test_compute_style_alpha_recovers_positive_intercept() -> None:
    rng = np.random.default_rng(42)
    idx = pd.date_range("2024-01-02", periods=60, freq="B")
    size = pd.Series(rng.normal(0, 0.01, size=60), index=idx, name="size")
    beta = pd.Series(rng.normal(0, 0.01, size=60), index=idx, name="beta")
    # True daily alpha = 0.001 (~25.2% annualized)
    port_ret = pd.Series(
        0.001 + 0.5 * size - 0.3 * beta + rng.normal(0, 0.0002, 60), index=idx
    )
    res = compute_style_alpha(port_ret, pd.concat([size, beta], axis=1))
    assert res["daily_alpha"] == pytest.approx(0.001, abs=1e-4)
    assert res["alpha_t_stat"] > 5.0
    assert res["r_squared"] > 0.8


def test_deflated_sharpe_ratio_decreases_with_more_trials() -> None:
    dsr_1 = deflated_sharpe_ratio(0.8, n_obs=252, num_trials=1)
    dsr_50 = deflated_sharpe_ratio(0.8, n_obs=252, num_trials=50)
    assert 0.0 <= dsr_50 < dsr_1 <= 1.0


def test_compute_ic_decay_returns_expected_horizons() -> None:
    rows = []
    for day_idx, day in enumerate(pd.date_range("2024-01-02", periods=15, freq="B")):
        for t in range(8):
            rows.append((day, f"{t:06d}.SZ", 10.0 + day_idx * 0.1 * (t + 1), float(t)))
    df = pd.DataFrame(rows, columns=["date", "ticker", "open", "score"])
    decay = compute_ic_decay(
        df[["date", "ticker", "score"]],
        df[["date", "ticker", "open"]],
        horizons=(1, 2, 5),
    )
    assert list(decay["horizon"]) == [1.0, 2.0, 5.0]
    assert (decay["rank_ic"] > 0.5).all()
