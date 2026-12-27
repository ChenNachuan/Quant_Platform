"""SimBroker backtest wiring for precomputed TransAlpha model scores.

Thin strategy wrapper delegating evaluation and attribution to
:mod:`research.backtest_metrics`.
"""

from __future__ import annotations

from datetime import date
from typing import Literal

import pandas as pd

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from research.backtest_metrics import (
    evaluate_buffered_portfolio,
    evaluate_index_enhancement_backtest,
    price_return_path,
    summarize_backtest,
    turnover_from_results,
)
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest
from research.ml.signal import MLSignalAdapter


class TransAlphaTopKStrategy(BaseCrossStrategy):
    """Long-only, equal-weight top-k strategy over ML scores."""

    def __init__(
        self, scores: pd.DataFrame, top_k: int = 50, rebalance_freq: str = "daily"
    ) -> None:
        if top_k < 1:
            raise ValueError("top_k must be positive")
        if rebalance_freq not in ("daily", "weekly", "monthly"):
            raise ValueError("rebalance_freq must be daily, weekly, or monthly")
        self._scores = MLSignalAdapter.from_scores(scores)
        self._scores["date"] = pd.to_datetime(self._scores["date"])
        self._top_k = top_k
        self._rebalance_freq = rebalance_freq

    @property
    def universe(self) -> list[str]:
        return sorted(self._scores["ticker"].unique().tolist())

    @property
    def rebalance_freq(self) -> str:
        return self._rebalance_freq

    def on_rebalance(
        self, date: date, bars: pd.DataFrame, positions: dict, account
    ) -> dict[str, float]:
        """Choose deterministic top-k scores available at the decision date."""
        del bars, positions, account
        day = pd.Timestamp(date).normalize()
        rows = self._scores.loc[self._scores["date"].dt.normalize() == day]
        rows = (
            rows.dropna(subset=["score"])
            .sort_values(["score", "ticker"], ascending=[False, True], kind="mergesort")
            .head(self._top_k)
        )
        if rows.empty:
            return {}
        weight = 1.0 / len(rows)
        return {ticker: weight for ticker in rows["ticker"]}


_turnover = turnover_from_results
_price_return_path = price_return_path
_summarize = summarize_backtest


def run_backtest_comparison(
    bars: pd.DataFrame,
    lightgbm_scores: pd.DataFrame,
    transalpha_scores: pd.DataFrame,
    *,
    top_k: int = 50,
    rebalance_freq: str = "daily",
    initial_cash: float = 1_000_000.0,
    risk: dict | None = None,
    price_convention: Literal["open", "close"] = "open",
    corporate_actions: list | None = None,
    defer_fills: bool = True,
) -> dict[str, dict[str, float]]:
    """Run the two model score sets through identical CrossSectionalBacktests."""
    required = {"date", "ticker", "open", "close", "volume"}
    missing = sorted(required - set(bars.columns))
    if missing:
        raise ValueError(f"bars is missing columns {missing}")
    work_bars = bars.copy()
    work_bars["date"] = pd.to_datetime(work_bars["date"])
    dates = sorted(work_bars["date"].dt.date.unique().tolist())
    if len(dates) < 2:
        raise ValueError("backtest requires at least two trading dates")

    def run(scores: pd.DataFrame) -> tuple[list[dict], SimBroker, pd.Series]:
        broker = SimBroker(
            {"initial_cash": initial_cash, "bars": work_bars, "risk": risk or {}}
        )
        strategy = TransAlphaTopKStrategy(
            scores, top_k=top_k, rebalance_freq=rebalance_freq
        )
        bt = CrossSectionalBacktest(broker)
        return (
            bt.run(
                strategy,
                work_bars,
                dates,
                corporate_actions=corporate_actions,
                defer_fills=defer_fills,
            ),
            broker,
            bt.nav_series,
        )

    lgbm_results, lgbm_broker, lgbm_nav = run(lightgbm_scores)
    trans_results, trans_broker, trans_nav = run(transalpha_scores)
    return {
        "lightgbm": summarize_backtest(
            lgbm_results,
            lgbm_broker,
            work_bars,
            dates,
            initial_cash,
            price_convention=price_convention,
            nav_series=lgbm_nav,
        ),
        "transalpha": summarize_backtest(
            trans_results,
            trans_broker,
            work_bars,
            dates,
            initial_cash,
            price_convention=price_convention,
            nav_series=trans_nav,
        ),
    }


__all__ = [
    "FeeModel",
    "TransAlphaTopKStrategy",
    "evaluate_buffered_portfolio",
    "evaluate_index_enhancement_backtest",
    "run_backtest_comparison",
]
