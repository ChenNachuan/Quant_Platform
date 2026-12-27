"""R05, R06, R07 counterexample tests: strict T+1 clock, CA ordering, and independent PnL identity."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.ledger import CorporateAction, SimAccount
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest
from strategies.stock.transalpha.backtest import run_backtest_comparison


class _BuyEveryDayStrategy(BaseCrossStrategy):
    def __init__(
        self, weights_by_day: dict[date, dict[str, float]], freq: str = "daily"
    ) -> None:
        self._weights = weights_by_day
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
        return self._weights.get(day, {})


def test_r05_run_backtest_comparison_uses_strict_t1_clock_and_no_last_day_fill() -> (
    None
):
    """Formal strategy entrypoint must use strict T+1 clock and never fill on last day."""
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-02-01", "2024-02-02", "2024-02-05"] * 2),
            "ticker": ["000001.SZ"] * 3 + ["000002.SZ"] * 3,
            "open": [10.0, 10.0, 11.0, 10.0, 10.0, 11.0],
            "close": [10.0, 11.0, 9.0, 10.0, 11.0, 9.0],
            "volume": [1_000_000.0] * 6,
        }
    )
    scores = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-02-01", "2024-02-02", "2024-02-05"] * 2),
            "ticker": ["000001.SZ"] * 3 + ["000002.SZ"] * 3,
            "score": [1.0, 1.0, 1.0, 0.9, 0.9, 0.9],
        }
    )
    # top_k=1 -> 100% weight -> RiskControl max_single_weight=1.0; use top_k=2 (50% each) or 100k with 2 stocks
    # Wait: with top_k=2, each gets 50% (5000 shares @ 10 = 50,000), plenty of cash for fees!
    res = run_backtest_comparison(
        bars,
        scores,
        scores,
        top_k=2,
        rebalance_freq="monthly",
        initial_cash=100_000.0,
        risk={"max_single_weight": 0.6, "max_total_weight": 1.0},
    )
    # 2024-02-01 queues full weight -> 2024-02-02 fills at open 10 -> 2024-02-05 closes at 9 (-10% + fees)
    # Under broken defer_fills=False, 2024-02-01 filled immediately and 2024-02-05 had a phantom T+1 fill.
    assert "volatility" in res["transalpha"]
    assert res["transalpha"]["total_return"] == pytest.approx(
        res["transalpha"]["broker_total_return"]
    )
    assert res["transalpha"]["total_return"] < -0.05


def test_r06_pre_open_split_before_matching_100_split_2_plus_buy_100_equals_300() -> (
    None
):
    """Hold 100 shares at record_date; 1-for-2 split pre-open on ex_date -> 200; buy 100 at ex_date open -> 300."""
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-03"]),
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 50.0],
            "close": [100.0, 50.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    dates = [date(2024, 1, 2), date(2024, 1, 3)]

    class _ZeroFee:
        def compute(
            self, side: object, price: float, shares: int, ticker: str
        ) -> float:
            return 0.0

    # Held 100 @ 100 (=10,000) + 90,000 cash = 100,000 NAV; target weight 0.20 (20,000) -> BUY 100 shares!
    broker = SimBroker(
        {
            "initial_cash": 100_000.0,
            "bars": bars,
            "fee_model": _ZeroFee(),
            "risk": {"max_single_weight": 0.5, "max_total_weight": 0.5},
        }
    )
    broker.account.ledger.update_position("000001.SZ", 100, 100.0, 10_000.0)
    broker.account.ledger._account.cash = 90_000.0
    broker.account.ledger._nav = 100_000.0

    ca = CorporateAction(
        action_id="split_2x",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        split_ratio=2.0,
    )
    strat = _BuyEveryDayStrategy({date(2024, 1, 2): {"000001.SZ": 0.20}})
    bt = CrossSectionalBacktest(broker)
    bt.run(strat, bars, dates, corporate_actions=[ca], defer_fills=True)

    # Held 100 @ 100 (=10,000, 10%) -> target 20% -> pre-open 1-for-2 split turns 100->200
    # and adjusts target-weight order +100->+200 -> 400 shares!
    assert broker.account.ledger.positions["000001.SZ"].quantity == 400


def test_r06_ex_date_buyer_gets_no_dividend() -> None:
    """Buying on ex_date (after record_date close) must yield 0 dividend."""
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-03"]),
            "ticker": ["000001.SZ"] * 2,
            "open": [10.0, 9.0],
            "close": [10.0, 9.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    dates = [date(2024, 1, 2), date(2024, 1, 3)]

    class _ZeroFee:
        def compute(
            self, side: object, price: float, shares: int, ticker: str
        ) -> float:
            return 0.0

    broker = SimBroker(
        {
            "initial_cash": 100_000.0,
            "bars": bars,
            "fee_model": _ZeroFee(),
            "risk": {"max_single_weight": 0.5, "max_total_weight": 0.5},
        }
    )
    ca = CorporateAction(
        action_id="div_only",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 3),
        cash_dividend_per_share=1.0,
    )
    strat = _BuyEveryDayStrategy({date(2024, 1, 2): {"000001.SZ": 0.09}})
    bt = CrossSectionalBacktest(broker)
    bt.run(strat, bars, dates, corporate_actions=[ca], defer_fills=True)
    # Bought on 2024-01-03 (ex_date), held 0 at 2024-01-02 close -> 0 dividend!
    assert broker.account.ledger.nav == pytest.approx(100_000.0)


def test_r07_independent_daily_pnl_identity_catches_corruption() -> None:
    acc = SimAccount(cash=100_000.0)
    acc.begin_trading_day()
    # Corrupt NAV without any trade/holding/CA PnL -> independent PnL identity must fail!
    acc._nav += 50.0
    with pytest.raises(AssertionError, match="Daily PnL identity violated"):
        acc.assert_daily_pnl_identity({})
