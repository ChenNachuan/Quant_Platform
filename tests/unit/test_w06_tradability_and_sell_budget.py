"""W06 counterexamples: suspended / zero-volume / limit-down sells cannot fund buys."""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pandas as pd

from execution.fee_model import FeeModel
from execution.order_generation import round_to_lots_and_recheck_cash


def test_w06_suspended_or_zero_volume_sell_rejected_and_provides_no_cash() -> None:
    """Counterexample: cash=0, A held 200 but suspended & volume=0 -> 0 orders approved."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d],
            "ticker": ["A", "B"],
            "open": [10.0, 10.0],
            "close": [10.0, 10.0],
            "volume": [0.0, 100_000.0],
            "suspended": [True, False],
        }
    )
    acct = SimpleNamespace(cash=0.0, holdings={"A": 200})
    orders = [
        {"ticker": "A", "side": "SELL", "shares": 200, "limit_price": 10.0},
        {"ticker": "B", "side": "BUY", "shares": 100, "limit_price": 10.0},
    ]
    checked = round_to_lots_and_recheck_cash(
        orders,
        acct,
        nav=2_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        lot_size=100,
    )
    assert checked == []


def test_w06_limit_down_sell_and_limit_up_buy_blocked_and_t1_locked() -> None:
    """Limit-down blocks SELL, limit-up blocks BUY, and locked_holdings blocks T+1 SELL."""
    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d, d],
            "ticker": ["LDN", "LUP", "LOCK"],
            "open": [10.0, 10.0, 10.0],
            "close": [10.0, 10.0, 10.0],
            "volume": [100_000.0, 100_000.0, 100_000.0],
            "limit_down": [True, False, False],
            "limit_up": [False, True, False],
        }
    )
    acct = SimpleNamespace(
        cash=5_000.0,
        holdings={"LDN": 100, "LOCK": 100},
        locked_holdings={"LOCK": 100},
    )
    orders = [
        {"ticker": "LDN", "side": "SELL", "shares": 100, "limit_price": 10.0},
        {"ticker": "LUP", "side": "BUY", "shares": 100, "limit_price": 10.0},
        {"ticker": "LOCK", "side": "SELL", "shares": 100, "limit_price": 10.0},
    ]
    checked = round_to_lots_and_recheck_cash(
        orders,
        acct,
        nav=7_000.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        lot_size=100,
    )
    assert checked == []
