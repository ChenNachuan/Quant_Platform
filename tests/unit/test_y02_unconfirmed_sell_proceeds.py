"""Y02 counterexamples: missing filled_shares on PARTIAL sell and generate_orders(recheck_cash=True)."""

from __future__ import annotations

from types import SimpleNamespace

import pandas as pd

from execution.fee_model import FeeModel
from execution.order_generation import generate_orders, round_to_lots_and_recheck_cash


def _bars() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"date": "2024-01-02", "ticker": "A", "close": 10.0, "volume": 100000},
            {"date": "2024-01-02", "ticker": "B", "close": 10.0, "volume": 100000},
        ]
    )


def test_y02_partial_sell_missing_filled_shares_gives_zero_confirmed_proceeds() -> None:
    account = SimpleNamespace(
        cash=0.0,
        holdings={"A": 1000},
        locked_holdings={},
    )
    orders = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 1000,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "fill_price": 10.0,
            # intentionally omit filled_shares!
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
        nav=10000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert buys == [], f"unconfirmed PARTIAL sell funded buy: {out}"


def test_y02_generate_orders_recheck_cash_does_not_spend_unfilled_sell() -> None:
    account = SimpleNamespace(
        cash=0.0,
        holdings={"A": 1000},
        locked_holdings={},
    )
    target_weights = pd.DataFrame(
        [
            {"ticker": "B", "weight": 0.5},
        ]
    )
    out = generate_orders(
        target_weights,
        account,
        nav=10000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        recheck_cash=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert buys == [], f"unfilled sell funded buy in generate_orders: {out}"


def test_y02_confirmed_partial_and_already_settled_do_not_double_count() -> None:
    # Already-settled sell must NOT add proceeds again on top of settled cash=1000.
    account = SimpleNamespace(
        cash=1000.0,
        holdings={"A": 1000},
        locked_holdings={},
    )
    orders = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 1000,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 1000,
            "fill_price": 10.0,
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
        nav=10000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert buys == [], f"already_settled sell double-counted proceeds: {out}"
