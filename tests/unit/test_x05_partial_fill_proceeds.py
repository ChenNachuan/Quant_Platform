"""X05 counterexamples: PARTIAL sell uses filled_shares/fill_price/real fee, not order qty."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pandas as pd

from execution.fee_model import FeeModel
from execution.order_generation import round_to_lots_and_recheck_cash


def test_x05_partial_sell_uses_actual_filled_shares_not_order_shares() -> None:
    """Counterexample: cash=0, A sell order 1000@10 PARTIAL filled=100@10 cannot fund B buy 500@10."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d],
            "ticker": ["A", "B"],
            "open": [10.0, 10.0],
            "close": [10.0, 10.0],
            "volume": [100_000.0, 100_000.0],
        }
    )
    acct = SimpleNamespace(cash=0.0, holdings={"A": 1000})
    orders = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 1000,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 100,
            "fill_price": 10.0,
        },
        {"ticker": "B", "side": "BUY", "shares": 500, "limit_price": 10.0},
    ]
    checked = round_to_lots_and_recheck_cash(
        orders,
        acct,
        nav=10_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        lot_size=100,
        confirmed_cash_only=True,
    )
    bought_b = sum(
        o["shares"] for o in checked if o["ticker"] == "B" and o["side"] == "BUY"
    )
    assert bought_b == 0


def test_x05_already_settled_sell_not_double_counted_and_fill_price_deviation() -> None:
    """already_settled=True must not add cash twice; lower fill_price caps buy budget."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d],
            "ticker": ["A", "B"],
            "open": [10.0, 10.0],
            "close": [10.0, 10.0],
            "volume": [100_000.0, 100_000.0],
        }
    )
    acct = SimpleNamespace(cash=0.0, holdings={"A": 1000})
    orders_settled = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 500,
            "fill_price": 10.0,
            "already_settled": True,
        },
        {"ticker": "B", "side": "BUY", "shares": 100, "limit_price": 10.0},
    ]
    checked_s = round_to_lots_and_recheck_cash(
        orders_settled,
        acct,
        nav=10_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        lot_size=100,
        confirmed_cash_only=True,
    )
    assert sum(o["shares"] for o in checked_s if o["ticker"] == "B") == 0

    orders_slip = [
        {
            "ticker": "A",
            "side": "SELL",
            "shares": 200,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 200,
            "fill_price": 4.0,  # actual proceeds ~800, less than 1000 needed for 100 B
        },
        {"ticker": "B", "side": "BUY", "shares": 100, "limit_price": 10.0},
    ]
    checked_sl = round_to_lots_and_recheck_cash(
        orders_slip,
        acct,
        nav=10_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        lot_size=100,
        confirmed_cash_only=True,
    )
    assert sum(o["shares"] for o in checked_sl if o["ticker"] == "B") == 0
