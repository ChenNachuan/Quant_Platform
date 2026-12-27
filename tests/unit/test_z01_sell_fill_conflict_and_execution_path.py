"""Z01 counterexamples: sell fill conflict with sellable/approved/cumulative qty and constrained execution path."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from execution.order_generation import round_to_lots_and_recheck_cash
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest


def _bars(d: str = "2024-01-02") -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "date": d,
                "ticker": "A",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000,
            },
            {
                "date": d,
                "ticker": "B",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000,
            },
        ]
    )


def test_z01_partial_fill_exceeding_sellable_raises_conflict() -> None:
    """Cash=0, A holds 1000 with 900 locked (sellable=100), SELL 1000 PARTIAL filled=800 must raise."""
    account = SimpleNamespace(
        cash=0.0,
        holdings={"A": 1000},
        locked_holdings={"A": 900},
    )
    orders = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 1000,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 800,
            "fill_price": 10.0,
            "fee": 10.0,
        },
        {
            "ticker": "B",
            "side": "BUY",
            "shares": 500,
            "limit_price": 10.0,
        },
    ]
    with pytest.raises(ValueError, match="exceed|conflict|sellable|approved"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=10_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01_cumulative_partial_fills_exceeding_order_qty_raises() -> None:
    account = SimpleNamespace(
        cash=0.0,
        holdings={"A": 1000},
        locked_holdings={},
    )
    orders = [
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 300,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 300,
            "fill_price": 10.0,
            "fee": 5.0,
        },
    ]
    with pytest.raises(ValueError, match="cumulative|exceed|conflict"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=10_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01_constrained_backtest_two_stage_recheck_cash_executes_sells_before_buys() -> (
    None
):
    """Real CrossSectionalBacktest(recheck_cash=True) rechecks buys against actual settled sell cash."""
    d1, d2 = date(2024, 1, 2), date(2024, 1, 3)
    bars = pd.DataFrame(
        [
            {
                "date": d1,
                "ticker": "A",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000.0,
            },
            {
                "date": d1,
                "ticker": "B",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000.0,
            },
            {
                "date": d2,
                "ticker": "A",
                "open": 10.0,
                "close": 10.0,
                "volume": 0.0,
                "suspended": True,
            },
            {
                "date": d2,
                "ticker": "B",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000.0,
            },
        ]
    )

    class _RotateStrategy(BaseCrossStrategy):
        rebalance_freq = "daily"
        universe = ["A", "B"]

        def on_rebalance(self, d, _bars, _pos, _acct):
            if d == d1:
                return {"B": 1.0}
            return {"B": 1.0}

    broker = SimBroker({"initial_cash": 10_000.0, "bars": bars, "risk": {}})
    # Start with 1000 shares of A and 0 cash
    broker.account.ledger.update_position("A", 1000, 10.0, 10_000.0)
    broker.account.ledger._account.cash = 0.0
    broker.account.ledger._nav = 10_000.0

    bt = CrossSectionalBacktest(broker)
    results = bt.run(
        _RotateStrategy(),
        bars,
        [d1, d2],
        defer_fills=True,
        recheck_cash=True,
    )
    # On d2, A is suspended so sell does NOT fill and cash stays 0 -> NO buy of B may be submitted!
    fills = results[0]["fills"] if results else []
    buys = [
        f for f in fills if f["side"] == "BUY" and f["status"] in ("FILLED", "PARTIAL")
    ]
    assert buys == [], (
        f"suspended sell must not allow buy under recheck_cash=True: {fills}"
    )
    assert broker.get_cash() >= -1e-9


def test_z01_fill_exceeding_submitted_order_qty_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 1000}, locked_holdings={})
    orders = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 200,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 300,
            "fill_price": 10.0,
            "fee": 5.0,
        },
    ]
    with pytest.raises(ValueError, match="exceeds submitted order quantity"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=10_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01_already_settled_with_submission_snapshot_not_falsely_rejected() -> None:
    # After selling 1000 shares, current holdings={}, cash=500.
    # Passing submission_sellable={"A": 1000} and real order_id validates historical fill cleanly
    # and already_settled=True does NOT double-count proceeds.
    account = SimpleNamespace(cash=500.0, holdings={}, locked_holdings={})
    orders = [
        {
            "order_id": "s_hist_1",
            "fill_id": "f_hist_1",
            "ticker": "A",
            "side": "SELL",
            "shares": 1000,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 1000,
            "fill_price": 10.0,
            "fee": 10.0,
            "already_settled": True,
        },
        {
            "ticker": "B",
            "side": "BUY",
            "shares": 500,
            "limit_price": 10.0,
        },
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=500.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 1000},
    )
    buys = [o for o in out if o["side"] == "BUY"]
    assert buys == [], f"already_settled sell double-counted proceeds: {out}"


def test_z01_partial_fill_uses_exact_net_proceeds_only() -> None:
    # Cash=0, A holds 1000 (sellable 1000), SELL 1000 PARTIAL filled=200 @ 10 fee=15 -> net=1985.
    # B BUY 500 @ 10 -> only 100 shares (1000 + fee <= 1985) allowed, NOT 200 (2000 + fee > 1985)!
    account = SimpleNamespace(cash=0.0, holdings={"A": 1000}, locked_holdings={})
    orders = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 1000,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 200,
            "fill_price": 10.0,
            "fee": 15.0,
        },
        {
            "ticker": "B",
            "side": "BUY",
            "shares": 500,
            "limit_price": 10.0,
        },
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=10_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1
    assert buys[0]["shares"] == 100
