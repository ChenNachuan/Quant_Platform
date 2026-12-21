"""Unit tests for Part B improvements: grid, 3-lens diagnostic, L2 paired IC, and factor families."""

from __future__ import annotations

import numpy as np
import pandas as pd

from factor_library.stock.extended_families import (
    AccrualsRatio,
    ConsensusEpsChg,
    NorthboundHoldChg,
    RevenueYoY,
)
from research.backtest_metrics import (
    evaluate_l2_incremental_ic,
    evaluate_three_lens_diagnostic,
    run_rebalance_grid,
)
from strategies.stock.transalpha.train import train_lightgbm_baseline


def test_rebalance_grid_and_three_lens_diagnostic() -> None:
    rng = np.random.default_rng(11)
    dates = pd.date_range("2024-01-02", periods=15, freq="B")
    tickers = [f"{i:06d}.SZ" for i in range(30)]
    rows = []
    bw_rows = []
    for d in dates:
        for i, t in enumerate(tickers):
            score = float(i) + rng.normal(0, 0.5)
            target = 0.0005 * (i - 15) + rng.normal(0, 0.005)
            rows.append((d, t, score, target))
            bw_rows.append((d, t, 1.0 / len(tickers)))
    df = pd.DataFrame(rows, columns=["date", "ticker", "score", "target"])
    bw = pd.DataFrame(bw_rows, columns=["date", "ticker", "weight"])

    grid = run_rebalance_grid(
        df[["date", "ticker", "score"]],
        df[["date", "ticker", "target"]],
        top_k=10,
        rebalance_freqs=("daily", "weekly"),
        buffer_ks=(10, 20),
        no_trade_bands=(0.0,),
        min_holding_days_list=(1,),
    )
    assert len(grid) == 4
    assert grid["net_sharpe"].is_monotonic_decreasing

    fut_ret = pd.Series(0.0002, index=dates)
    lenses = evaluate_three_lens_diagnostic(
        df[["date", "ticker", "score"]],
        df[["date", "ticker", "target"]],
        bw,
        futures_returns=fut_ret,
        futures_basis_annual=0.02,
        top_k=10,
        buffer_k=20,
    )
    assert set(lenses) == {"pure_long", "index_enhancement", "market_neutral"}
    assert lenses["index_enhancement"]["excess_annualized_return"] > 0.0


def test_l2_incremental_ic_detects_improvement() -> None:
    dates = pd.date_range("2024-01-02", periods=6, freq="B")
    rows = []
    for d in dates:
        for i in range(20):
            rows.append((d, f"{i:06d}.SZ", float(i % 3), float(i), float(i)))
    df = pd.DataFrame(rows, columns=["date", "ticker", "base", "full", "target"])
    res = evaluate_l2_incremental_ic(
        df[["date", "ticker", "base"]].rename(columns={"base": "score"}),
        df[["date", "ticker", "full"]].rename(columns={"full": "score"}),
        df[["date", "ticker", "target"]],
    )
    assert res["delta_rank_ic"] > 0.5


def test_lightgbm_baseline_supports_normalize_target() -> None:
    rng = np.random.default_rng(3)
    dates = pd.date_range("2024-01-02", periods=8, freq="B")
    rows = [
        (d, f"{t:06d}.SZ", float(t), 0.01 * t + rng.normal(0, 0.001))
        for d in dates
        for t in range(10)
    ]
    panel = pd.DataFrame(rows, columns=["date", "ticker", "f1", "target"])
    preds = train_lightgbm_baseline(
        panel,
        ["f1"],
        train_end="2024-01-08",
        params={"n_estimators": 5},
        normalize_target=True,
    )
    assert not preds.empty
    assert np.isfinite(preds["score"]).all()


def test_extended_factor_families_compute() -> None:
    dates = pd.date_range("2024-01-02", periods=25, freq="B")
    inc = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 25,
            "revenue": np.linspace(100.0, 200.0, 25),
            "net_profit": np.linspace(10.0, 25.0, 25),
        }
    )
    cf = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 25,
            "operating_cashflow": np.linspace(8.0, 20.0, 25),
        }
    )
    hsgt = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 25,
            "ratio": np.linspace(1.0, 2.0, 25),
        }
    )
    cons = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 25,
            "eps_avg": np.linspace(1.0, 1.5, 25),
        }
    )
    assert not RevenueYoY().compute({"cn_stock_fundamental_income": inc}).dropna().empty
    assert (
        not AccrualsRatio()
        .compute(
            {"cn_stock_fundamental_income": inc, "cn_stock_fundamental_cashflow": cf}
        )
        .dropna()
        .empty
    )
    assert not NorthboundHoldChg().compute({"cn_stock_hsgt_hold": hsgt}).dropna().empty
    assert (
        not ConsensusEpsChg()
        .compute({"cn_stock_fundamental_consensus": cons})
        .dropna()
        .empty
    )
