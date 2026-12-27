"""Z01-B counterexamples: split fills on same order_id, cumulative consistency, and idempotent replay."""

from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest

from execution.fee_model import FeeModel
from execution.order_generation import round_to_lots_and_recheck_cash


def _bars() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"date": "2024-01-02", "ticker": "A", "close": 10.0, "volume": 1_000_000},
            {"date": "2024-01-02", "ticker": "B", "close": 10.0, "volume": 1_000_000},
        ]
    )


def test_z01b_500_split_200_plus_300_funds_buy_400() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "fill_id": "f1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 200,
            "cumulative_filled_shares": 200,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {
            "order_id": "s1",
            "fill_id": "f2",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 300,
            "cumulative_filled_shares": 500,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0},
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"got {out}"


def test_z01b_500_split_100_200_200_funds_buy_400() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "fill_id": "f1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 100,
            "cumulative_filled_shares": 100,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {
            "order_id": "s1",
            "fill_id": "f2",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 200,
            "cumulative_filled_shares": 300,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {
            "order_id": "s1",
            "fill_id": "f3",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 200,
            "cumulative_filled_shares": 500,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0},
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"got {out}"


def test_z01b_replay_same_fill_id_does_not_double_count_cash() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    f1 = {
        "order_id": "s1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "filled_shares": 200,
        "cumulative_filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
    }
    orders = [
        dict(f1),
        dict(f1),  # exact replay must NOT double count 2000 proceeds!
        {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0},
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    # Net proceeds from single f1 = 1995 -> only 100 shares of B allowed, NOT 300!
    assert len(buys) == 1 and buys[0]["shares"] == 100, f"got {out}"


def test_z01b_inconsistent_filled_and_cumulative_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "fill_id": "f1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 200,
            "cumulative_filled_shares": 250,  # inconsistent!
            "fill_price": 10.0,
            "fee": 5.0,
        },
    ]
    with pytest.raises(ValueError, match="inconsistent|cumulative"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b_500_split_300_plus_300_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 1000}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "fill_id": "f1",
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
            "fill_id": "f2",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 300,
            "fill_price": 10.0,
            "fee": 5.0,
        },
    ]
    with pytest.raises(ValueError, match="cumulative|exceed"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=10_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )
