"""Z01-B3 counterexamples on bb35cea: current sellable quota management."""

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


def test_z01b3_1_two_new_sells_with_snapshot_cannot_exceed_500() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "n1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
        },
        {
            "order_id": "n2",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
        },
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    total_sell = sum(
        o["shares"] for o in out if o["side"] == "SELL" and o["ticker"] == "A"
    )
    assert total_sell <= 500, f"approved {total_sell} > 500: {out}"


def test_z01b3_2_zero_holdings_with_snapshot_approves_zero_new_sell() -> None:
    account = SimpleNamespace(cash=5_000.0, holdings={}, locked_holdings={})
    orders = [
        {
            "order_id": "n1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
        },
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    total_sell = sum(
        o["shares"] for o in out if o["side"] == "SELL" and o["ticker"] == "A"
    )
    assert total_sell == 0, f"approved {total_sell} > 0: {out}"


@pytest.mark.parametrize("new_first", [False, True])
def test_z01b3_3_partial_settled_plus_unsettled_leaves_zero_for_new_sell(
    new_first: bool,
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    hist_orders = [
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
            "already_settled": True,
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
            "already_settled": False,
        },
    ]
    new_order = {
        "order_id": "n1",
        "ticker": "A",
        "side": "SELL",
        "shares": 300,
        "limit_price": 10.0,
    }
    orders = ([new_order] + hist_orders) if new_first else (hist_orders + [new_order])
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_995.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    new_sells = [o for o in out if o.get("order_id") == "n1"]
    assert new_sells == [], f"new_first={new_first} approved new sell: {new_sells}"


@pytest.mark.parametrize("new_first", [False, True])
def test_z01b3_4_two_unsettled_splits_200_300_leave_zero_for_new_sell(
    new_first: bool,
) -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    hist_orders = [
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
            "already_settled": False,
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
            "already_settled": False,
        },
    ]
    new_order = {
        "order_id": "n1",
        "ticker": "A",
        "side": "SELL",
        "shares": 300,
        "limit_price": 10.0,
    }
    orders = ([new_order] + hist_orders) if new_first else (hist_orders + [new_order])
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    new_sells = [o for o in out if o.get("order_id") == "n1"]
    assert new_sells == [], f"new_first={new_first} approved new sell: {new_sells}"


def test_z01b3_5_two_orders_each_filled_500_exceeding_sellable_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "fill_id": "f1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 500,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {
            "order_id": "s2",
            "fill_id": "f2",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "filled_shares": 500,
            "fill_price": 10.0,
            "fee": 5.0,
        },
        {"ticker": "B", "side": "BUY", "shares": 900, "limit_price": 10.0},
    ]
    with pytest.raises(ValueError, match="(?i)exceed|conflict"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
            submission_sellable={"A": 500},
        )
