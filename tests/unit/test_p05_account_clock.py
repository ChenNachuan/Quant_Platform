"""P05 counterexample tests: unified daily account NAV, trading clock, and corporate actions."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.ledger import CorporateAction, SimAccount
from research.backtest_metrics import summarize_backtest
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest


class _FixedBuyDay1Strategy(BaseCrossStrategy):
    def __init__(self, freq: str = "daily") -> None:
        self._freq = freq

    @property
    def universe(self) -> list[str]:
        return ["000001.SZ"]

    @property
    def rebalance_freq(self) -> str:
        return self._freq

    def on_rebalance(
        self, day: date, bars: pd.DataFrame, positions: dict[str, int], account: object
    ) -> dict[str, float]:
        return {"000001.SZ": 0.10}


def test_three_day_nav_cash_and_daily_pnl_identity() -> None:
    """Cash 100000 -> Jan 31 monthly rebalance (10% = 1000 shares); Feb 1 (non-rebalance) buy 1000 @ 10 (fee 5),
    close 11 -> cash=89995, nav=100995; Feb 2 (non-rebalance) close 9 -> nav=98995.
    """
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-02-01", "2024-02-02", "2024-02-05"]),
            "ticker": ["000001.SZ"] * 3,
            "open": [10.0, 10.0, 11.0],
            "close": [10.0, 11.0, 9.0],
            "volume": [1_000_000.0] * 3,
        }
    )
    dates = [date(2024, 2, 1), date(2024, 2, 2), date(2024, 2, 5)]

    class _FixedFeeModel:
        def compute(
            self,
            side: object,
            price: float,
            shares: int,
            ticker: str,
        ) -> float:
            del side, price, shares, ticker
            return 5.0

    # Monthly rebalance selects 2024-01-31; Feb 1 & Feb 2 are non-rebalance days!
    broker = SimBroker(
        {
            "initial_cash": 100_000.0,
            "bars": bars,
            "fee_model": _FixedFeeModel(),
        }
    )
    bt = CrossSectionalBacktest(broker)
    results = bt.run(
        _FixedBuyDay1Strategy(freq="monthly"), bars, dates, defer_fills=True
    )

    # All 3 trading days must appear in daily NAV even when rebalance_freq='monthly'
    assert hasattr(bt, "nav_series")
    nav = bt.nav_series
    assert list(nav.index) == dates
    assert nav.loc[date(2024, 2, 1)] == pytest.approx(100_000.0)
    assert nav.loc[date(2024, 2, 2)] == pytest.approx(100_995.0)
    assert nav.loc[date(2024, 2, 5)] == pytest.approx(98_995.0)
    assert broker.account.cash == pytest.approx(89_995.0)

    summary = summarize_backtest(
        results, broker, bars, dates, 100_000.0, nav_series=nav
    )
    assert summary["total_return"] == pytest.approx(98_995.0 / 100_000.0 - 1.0)
    assert "volatility" in summary


def test_suspension_insufficient_cash_and_last_day_edge_cases() -> None:
    """Suspended fill day, insufficient cash, and last-day rebalance must not corrupt NAV."""
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"]),
            "ticker": ["000001.SZ"] * 3,
            "open": [10.0, 10.0, 10.0],
            "close": [10.0, 10.0, 10.0],
            # Day 2 (2024-01-03) suspended (volume=0)
            "volume": [1_000_000.0, 0.0, 1_000_000.0],
        }
    )
    dates = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)]
    broker = SimBroker({"initial_cash": 10_000.0, "bars": bars})
    bt = CrossSectionalBacktest(broker)
    results = bt.run(_FixedBuyDay1Strategy(freq="daily"), bars, dates, defer_fills=True)
    assert list(bt.nav_series.index) == dates
    # Day 2 suspended -> rejected/unfilled, Day 3 fills -> asset identity still holds
    broker.account.ledger.assert_asset_identity()
    # Last trading day (2024-01-04) has no T+1 session so only 2 rebalance fills occur
    assert len(results) == 2


def test_corporate_actions_dividend_receivable_split_and_idempotency() -> None:
    acc = SimAccount(cash=10_000.0)
    acc.update_position("000001.SZ", quantity=100, avg_cost=10.0, market_value=1_000.0)
    # Sync cash for initial position purchase
    acc._account.cash = 9_000.0
    acc._nav = 10_000.0

    action = CorporateAction(
        action_id="ca_2024_01",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 5),
        cash_dividend_per_share=0.5,
        split_ratio=2.0,
    )
    # 1) Record date captures eligible qty=100
    acc.apply_corporate_action(action, day=date(2024, 1, 2))
    # 2) Ex-date: split 2x -> qty=200, avg_cost=5.0, receivable=50.0 (cash still 9000)
    acc.apply_corporate_action(action, day=date(2024, 1, 3))
    assert acc.positions["000001.SZ"].quantity == 200
    assert acc.positions["000001.SZ"].avg_cost == pytest.approx(5.0)
    assert acc.dividend_receivable == pytest.approx(50.0)
    assert acc.cash == pytest.approx(9_000.0)
    # Re-applying ex-date must be idempotent
    acc.apply_corporate_action(action, day=date(2024, 1, 3))
    assert acc.positions["000001.SZ"].quantity == 200
    assert acc.dividend_receivable == pytest.approx(50.0)

    # 3) Payout date: receivable 50 -> cash +50, nav unchanged
    nav_before_payout = acc.nav
    acc.apply_corporate_action(action, day=date(2024, 1, 5))
    assert acc.dividend_receivable == pytest.approx(0.0)
    assert acc.cash == pytest.approx(9_050.0)
    assert acc.nav == pytest.approx(nav_before_payout)
    # Re-applying payout must be idempotent
    acc.apply_corporate_action(action, day=date(2024, 1, 5))
    assert acc.cash == pytest.approx(9_050.0)
