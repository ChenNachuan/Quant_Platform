"""S04 counterexample tests: synchronizing pending orders across pre-open corporate actions."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.ledger import CorporateAction
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest


class _WeightStrategy(BaseCrossStrategy):
    def __init__(self, weights_by_day: dict[date, dict[str, float]]) -> None:
        self._weights = weights_by_day

    @property
    def universe(self) -> list[str]:
        return ["000001.SZ"]

    @property
    def rebalance_freq(self) -> str:
        return "daily"

    def on_rebalance(
        self, day: date, bars: pd.DataFrame, positions: dict[str, int], account: object
    ) -> dict[str, float]:
        return self._weights.get(day, {})


class _ZeroFee:
    def compute(self, side: object, price: float, shares: int, ticker: str) -> float:
        return 0.0


def _seed_broker(bars: pd.DataFrame) -> SimBroker:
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
    return broker


def _two_day_split_bars() -> tuple[pd.DataFrame, list[date], CorporateAction]:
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
    ca = CorporateAction(
        action_id="split_2x",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        split_ratio=2.0,
    )
    return bars, dates, ca


def test_s04_target_weight_0pct_after_1_for_2_split_liquidates_to_zero() -> None:
    """Held 100 -> target 0% -> 1-for-2 split -> SELL 200 -> final 0 shares (NOT 100!)."""
    bars, dates, ca = _two_day_split_bars()
    broker = _seed_broker(bars)
    bt = CrossSectionalBacktest(broker)
    bt.run(
        _WeightStrategy({date(2024, 1, 2): {}}),
        bars,
        dates,
        corporate_actions=[ca],
        defer_fills=True,
    )
    qty = broker.account.ledger.positions.get("000001.SZ")
    assert (qty.quantity if qty is not None else 0) == 0
    assert broker.account.ledger.nav == pytest.approx(100_000.0)


def test_s04_target_weight_20pct_after_1_for_2_split_reaches_400_shares() -> None:
    """Held 100 (10%) -> target 20% -> 1-for-2 split -> BUY 200 -> final 400 shares."""
    bars, dates, ca = _two_day_split_bars()
    broker = _seed_broker(bars)
    bt = CrossSectionalBacktest(broker)
    bt.run(
        _WeightStrategy({date(2024, 1, 2): {"000001.SZ": 0.20}}),
        bars,
        dates,
        corporate_actions=[ca],
        defer_fills=True,
    )
    assert broker.account.ledger.positions["000001.SZ"].quantity == 400
    assert broker.account.ledger.nav == pytest.approx(100_000.0)


def test_s04_hold_target_weight_10pct_after_1_for_2_split_stays_200_shares() -> None:
    """Held 100 (10%) -> target 10% -> 1-for-2 split -> 0 orders -> final 200 shares."""
    bars, dates, ca = _two_day_split_bars()
    broker = _seed_broker(bars)
    bt = CrossSectionalBacktest(broker)
    bt.run(
        _WeightStrategy({date(2024, 1, 2): {"000001.SZ": 0.10}}),
        bars,
        dates,
        corporate_actions=[ca],
        defer_fills=True,
    )
    assert broker.account.ledger.positions["000001.SZ"].quantity == 200
    assert broker.account.ledger.nav == pytest.approx(100_000.0)


def test_s04_fixed_post_split_buy_100_shares_equals_300_shares() -> None:
    """Explicit fixed-share post-split order (+100) + pre-open split (100->200) -> 300 shares."""
    bars, dates, ca = _two_day_split_bars()
    broker = _seed_broker(bars)
    # Apply pre-open split (100 -> 200) then settle explicit fixed_shares BUY 100 @ 50
    broker.account.ledger.begin_trading_day()
    broker.account.ledger.apply_close_corporate_action(ca, day=date(2024, 1, 2))
    broker.account.ledger.apply_pre_open_corporate_action(ca, day=date(2024, 1, 3))
    broker.fill_date = date(2024, 1, 3)
    broker.decision_date = date(2024, 1, 2)
    fills = broker.submit_orders(
        [
            {
                "ticker": "000001.SZ",
                "side": "BUY",
                "shares": 100,
                "limit_price": 50.0,
                "order_basis": "fixed_shares",
            }
        ]
    )
    assert fills[0]["status"] == "FILLED"
    assert broker.account.ledger.positions["000001.SZ"].quantity == 300


def test_s04_consecutive_ca_sell_after_record_date_and_dividend_payout() -> None:
    """Sell on ex_date open after holding at record_date close still receives dividend at payout_date."""
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"]),
            "ticker": ["000001.SZ"] * 3,
            "open": [100.0, 95.0, 95.0],
            "close": [100.0, 95.0, 95.0],
            "volume": [1_000_000.0] * 3,
        }
    )
    dates = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)]
    broker = _seed_broker(bars)
    ca = CorporateAction(
        action_id="div_5",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 4),
        cash_dividend_per_share=5.0,
    )
    bt = CrossSectionalBacktest(broker)
    bt.run(
        _WeightStrategy({date(2024, 1, 2): {}, date(2024, 1, 3): {}}),
        bars,
        dates,
        corporate_actions=[ca],
        defer_fills=True,
    )
    # 100 shares * 5.0 dividend = 500; sold 100 @ 95 (ex_date open) -> cash=100_000 at payout_date!
    assert broker.account.ledger.dividend_receivable == pytest.approx(0.0)
    assert broker.account.ledger.cash == pytest.approx(100_000.0)
    assert broker.account.ledger.nav == pytest.approx(100_000.0)
