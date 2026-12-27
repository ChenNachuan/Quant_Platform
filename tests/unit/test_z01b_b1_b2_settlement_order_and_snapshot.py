"""Z01-B1 & Z01-B2 counterexamples on de74209."""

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


@pytest.mark.parametrize(
    "sequence",
    [
        [False, True],  # [unsettled, settled]
        [True, False],  # [settled, unsettled]
        [True],  # [settled]
    ],
)
def test_z01b1_same_fill_settlement_status_order_independent(
    sequence: list[bool],
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    orders = [
        {
            "order_id": "s",
            "fill_id": "f1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 200,
            "fill_price": 10.0,
            "fee": 5.0,
            "already_settled": settled,
        }
        for settled in sequence
    ]
    orders.append({"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0})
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
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 100, f"seq={sequence} got {out}"


@pytest.mark.parametrize(
    "field,bad_val", [("filled_shares", 300), ("fill_price", 11.0), ("fee", 9.0)]
)
def test_z01b1_same_fill_id_conflicting_payload_raises(
    field: str, bad_val: float
) -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    base = {
        "order_id": "s",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
    }
    bad = dict(base)
    bad[field] = bad_val
    with pytest.raises(ValueError, match="(?i)conflict"):
        round_to_lots_and_recheck_cash(
            [base, bad],
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b2_all_settled_zero_holdings_validates_against_submission_snapshot() -> (
    None
):
    account = SimpleNamespace(cash=4990.0, holdings={}, locked_holdings={})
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
            "already_settled": True,
        },
        {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0},
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_990.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"got {out}"


def test_z01b2_partial_settled_then_unsettled_allows_buy_400() -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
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
        {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0},
    ]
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
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"got {out}"
