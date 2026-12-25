"""V07 counterexamples and integration tests for cumulative weight caps and real sell budget."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pandas as pd

from execution.fee_model import FeeModel
from execution.order_generation import generate_orders, round_to_lots_and_recheck_cash


def test_v07_cumulative_buy_orders_same_ticker_respect_max_weight() -> None:
    """Counterexample: two 100-share BUY orders for same ticker must not exceed 10% cap."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d],
            "ticker": ["000001.SZ"],
            "open": [10.0],
            "close": [10.0],
            "volume": [1_000_000.0],
        }
    )
    acct = SimpleNamespace(cash=10_000.0, holdings={})
    orders = [
        {"ticker": "000001.SZ", "side": "BUY", "shares": 100, "limit_price": 10.0},
        {"ticker": "000001.SZ", "side": "BUY", "shares": 100, "limit_price": 10.0},
    ]
    checked = round_to_lots_and_recheck_cash(
        orders,
        acct,
        nav=10_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        max_weight=0.10,
        lot_size=100,
    )
    total_shares = sum(o["shares"] for o in checked if o["ticker"] == "000001.SZ")
    assert total_shares == 100


def test_v07_phantom_sell_without_holdings_cannot_fund_buys() -> None:
    """Counterexample: SELL 200 with 0 holdings must be rejected and provide 0 cash budget."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d],
            "ticker": ["000001.SZ", "000002.SZ"],
            "open": [10.0, 10.0],
            "close": [10.0, 10.0],
            "volume": [1_000_000.0, 1_000_000.0],
        }
    )
    acct = SimpleNamespace(cash=0.0, holdings={})
    orders = [
        {"ticker": "000001.SZ", "side": "SELL", "shares": 200, "limit_price": 10.0},
        {"ticker": "000002.SZ", "side": "BUY", "shares": 100, "limit_price": 10.0},
    ]
    checked = round_to_lots_and_recheck_cash(
        orders,
        acct,
        nav=10_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        max_weight=0.50,
        lot_size=100,
    )
    assert checked == []


def test_v07_generate_orders_enforces_cash_and_max_weight() -> None:
    """Integration: generate_orders applies round_to_lots_and_recheck_cash."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d],
            "ticker": ["000001.SZ", "000002.SZ"],
            "open": [10.0, 10.0],
            "close": [10.0, 10.0],
            "volume": [1_000_000.0, 1_000_000.0],
        }
    )
    acct = SimpleNamespace(cash=1_100.0, holdings={})
    weights = pd.DataFrame({"ticker": ["000001.SZ", "000002.SZ"], "weight": [0.5, 0.5]})
    orders = generate_orders(
        weights,
        acct,
        nav=10_000.0,
        bars=bars,
        asof=d,
        lot_size=100,
        recheck_cash=True,
    )
    total_buy_cost = sum(
        o["shares"] * o["limit_price"]
        + FeeModel().compute("BUY", o["limit_price"], o["shares"], o["ticker"])
        for o in orders
        if o["side"] == "BUY"
    )
    assert total_buy_cost <= acct.cash + 1e-9
