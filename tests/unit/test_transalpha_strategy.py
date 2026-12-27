"""Focused contracts for the isolated TransAlpha experiment package."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from strategies.stock.transalpha.backtest import (
    TransAlphaTopKStrategy,
    evaluate_buffered_portfolio,
)
from strategies.stock.transalpha.train import (
    compute_forward_open_return,
    evaluate_pure_alpha_ic,
    evaluate_stratified_ic,
    prune_collinear_features,
    run_walk_forward_transalpha,
    train_lightgbm_baseline,
    train_transalpha,
)


def test_forward_open_return_is_adjusted_and_has_no_lookahead() -> None:
    bars = pd.DataFrame(
        {
            "date": pd.date_range("2024-01-02", periods=4, freq="B"),
            "ticker": ["000001.SZ"] * 4,
            "open": [10.0, 11.0, 12.0, 13.0],
            "adjfactor": [1.0, 2.0, 2.0, 2.0],
        }
    )
    target = compute_forward_open_return(bars)
    # Decision on day 0 enters at adjusted day-1 open (22), exits at day-2 (24).
    assert target.iloc[0] == pytest.approx(24 / 22 - 1)
    assert pd.isna(target.iloc[-1]) and pd.isna(target.iloc[-2])


def test_prune_collinear_features_drops_redundant_column() -> None:
    frame = pd.DataFrame(
        {"a": np.arange(20), "b": np.arange(20) * 3, "c": np.tile([0, 1], 10)}
    )
    kept, dropped = prune_collinear_features(frame, ["a", "b", "c"], threshold=0.85)
    assert kept == ["a", "c"]
    assert dropped[0][:2] == ("b", "a")


def test_evaluate_stratified_ic_includes_index_universes() -> None:
    rows = []
    for day in pd.date_range("2024-01-02", periods=3, freq="B"):
        for number in range(10):
            rows.append((day, f"{number:06d}.SZ", float(number)))
    preds = pd.DataFrame(rows, columns=["date", "ticker", "score"])
    targets = preds.rename(columns={"score": "target"})
    weights = pd.concat(
        [
            preds[["date", "ticker"]].assign(index_code=code)
            for code in ("000300.SH", "000905.SH", "000852.SH")
        ],
        ignore_index=True,
    )
    report = evaluate_stratified_ic(preds, targets, weights)
    assert report["All-A"]["rank_ic"] == pytest.approx(1.0)
    assert report["CSI 300"]["quantile_spread"] > 0
    assert set(report) == {"All-A", "CSI 300", "CSI 500", "CSI 1000"}


def test_top_k_weights_sum_to_one() -> None:
    scores = pd.DataFrame(
        {
            "date": ["2024-01-02"] * 3,
            "ticker": ["a", "b", "c"],
            "score": [1.0, 3.0, 2.0],
        }
    )
    weights = TransAlphaTopKStrategy(scores, top_k=2).on_rebalance(
        date(2024, 1, 2), pd.DataFrame(), {}, None
    )
    assert list(weights) == ["b", "c"]
    assert sum(weights.values()) == 1.0


def test_lightgbm_and_transalpha_smoke() -> None:
    rows = []
    rng = np.random.default_rng(7)
    for day_number, day in enumerate(pd.date_range("2024-01-02", periods=9, freq="B")):
        for ticker_number in range(5):
            first = rng.normal() + ticker_number * 0.1
            second = rng.normal()
            rows.append(
                (
                    day,
                    f"{ticker_number:06d}.SZ",
                    first,
                    second,
                    0.02 * first - 0.01 * second + day_number * 0.0001,
                )
            )
    panel = pd.DataFrame(rows, columns=["date", "ticker", "f1", "f2", "target"])
    lgbm = train_lightgbm_baseline(
        panel, ["f1", "f2"], train_end="2024-01-09", params={"n_estimators": 5}
    )
    transformer = train_transalpha(
        panel, ["f1", "f2"], train_end="2024-01-09", seq_len=3, d_model=8, epochs=1
    )
    for predictions in (lgbm, transformer):
        assert list(predictions.columns) == ["date", "ticker", "score"]
        assert not predictions.empty
        assert np.isfinite(predictions["score"]).all()


def test_pure_alpha_ic_neutralizes_exposures_and_breaks_down_years() -> None:
    rows = []
    metadata = []
    for day in (pd.Timestamp("2024-12-30"), pd.Timestamp("2025-01-02")):
        for number in range(12):
            ticker = f"{number:06d}.SZ"
            industry = "bank" if number % 2 else "tech"
            log_cap = float(number + 1)
            residual = float((number * 7) % 11 - 5)
            # Score is deliberately dominated by exposures; target is pure alpha.
            rows.append(
                (
                    day,
                    ticker,
                    100 * (industry == "tech") + 10 * log_cap + residual,
                    residual,
                )
            )
            metadata.append((day, ticker, industry, log_cap))
    frame = pd.DataFrame(rows, columns=["date", "ticker", "score", "target"])
    exposures = pd.DataFrame(
        metadata, columns=["date", "ticker", "industry", "ln_market_cap"]
    )

    report = evaluate_pure_alpha_ic(
        frame[["date", "ticker", "score"]],
        frame[["date", "ticker", "target"]],
        industry_df=exposures[["date", "ticker", "industry"]],
        mcap_df=exposures[["date", "ticker", "ln_market_cap"]],
    )

    assert report["All-A"]["rank_ic"] > 0.9  # type: ignore[index]
    assert set(report["by_year"]) == {"2024", "2025"}  # type: ignore[arg-type]


def test_buffered_portfolio_reduces_turnover_and_charges_fees() -> None:
    rows = []
    for day_number, day in enumerate(pd.date_range("2024-01-02", periods=4, freq="B")):
        for number in range(200):
            # Alternate the top-50 with ranks 101--150.  The first book remains
            # inside buffer-150, while a plain top-50 replaces it every day.
            in_first_book = number < 50
            score = number
            if day_number % 2:
                score = 300 - number if in_first_book else score
            rows.append((day, f"{number:06d}.SZ", float(score), 0.001))
    frame = pd.DataFrame(rows, columns=["date", "ticker", "score", "target"])

    buffered = evaluate_buffered_portfolio(
        frame[["date", "ticker", "score"]],
        frame[["date", "ticker", "target"]],
        top_k=50,
        buffer_k=150,
    )
    unbuffered = evaluate_buffered_portfolio(
        frame[["date", "ticker", "score"]],
        frame[["date", "ticker", "target"]],
        top_k=50,
        buffer_k=50,
    )

    assert buffered["mean_one_way_turnover"] < unbuffered["mean_one_way_turnover"]
    assert buffered["net_return"] < buffered["gross_return"]


def test_walk_forward_transalpha_smoke_on_multiyear_panel() -> None:
    rows = []
    rng = np.random.default_rng(9)
    for day_number, day in enumerate(
        pd.date_range("2021-01-04", "2023-04-28", freq="B")
    ):
        for ticker_number in range(4):
            feature = rng.normal() + ticker_number
            rows.append(
                (
                    day,
                    f"{ticker_number:06d}.SZ",
                    feature,
                    0.01 * feature + day_number * 0.00001,
                )
            )
    panel = pd.DataFrame(rows, columns=["date", "ticker", "feature", "target"])

    predictions = run_walk_forward_transalpha(
        panel,
        ["feature"],
        train_years=1,
        step_months=12,
        val_days=5,
        purge_days=1,
        seq_len=3,
        d_model=4,
        dropout=0.0,
        epochs=1,
        early_stopping_patience=1,
    )

    assert list(predictions.columns) == ["date", "ticker", "score"]
    assert not predictions.empty
    assert np.isfinite(predictions["score"]).all()
