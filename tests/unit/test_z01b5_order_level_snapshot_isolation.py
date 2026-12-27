"""Z01-B5 counterexamples and regression tests: per-order sellable_at_submit isolation."""

from __future__ import annotations

import itertools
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


def _s1_and_s2(
    *, s1_settled: bool = True, s2_settled: bool = False
) -> tuple[dict, dict]:
    s1 = {
        "order_id": "S1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 200,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
        "sellable_at_submit": 500,
        "already_settled": s1_settled,
    }
    s2 = {
        "order_id": "S2",
        "fill_id": "f2",
        "ticker": "A",
        "side": "SELL",
        "shares": 300,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 300,
        "fill_price": 10.0,
        "fee": 5.0,
        "sellable_at_submit": 300,
        "already_settled": s2_settled,
    }
    return s1, s2


@pytest.mark.parametrize("reverse_order", [False, True])
def test_z01b5_independent_order_snapshots_order_invariant(reverse_order: bool) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    s1, s2 = _s1_and_s2(s1_settled=True, s2_settled=False)
    buy_b = {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0}
    orders = [s2, s1, buy_b] if reverse_order else [s1, s2, buy_b]

    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_995.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"got {out}"


def test_z01b5_per_order_snapshot_violation_rejected() -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    bad_s1 = {
        "order_id": "S1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 600,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 600,
        "fill_price": 10.0,
        "fee": 5.0,
        "sellable_at_submit": 500,
        "already_settled": True,
    }
    with pytest.raises(ValueError, match="(?i)exceed|sellable"):
        round_to_lots_and_recheck_cash(
            [bad_s1],
            account,
            nav=4_995.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b5_conflicting_sellable_at_submit_same_order_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    r1 = {
        "order_id": "S1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
        "sellable_at_submit": 500,
        "already_settled": True,
    }
    r2 = {
        "order_id": "S1",
        "fill_id": "f2",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 300,
        "fill_price": 10.0,
        "fee": 5.0,
        "sellable_at_submit": 300,
        "already_settled": False,
    }
    with pytest.raises(ValueError, match="(?i)conflict|sellable_at_submit"):
        round_to_lots_and_recheck_cash(
            [r1, r2],
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


@pytest.mark.parametrize("reverse_order", [False, True])
def test_z01b5_propagates_order_snapshot_across_split_reports(
    reverse_order: bool,
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    r1 = {
        "order_id": "S1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
        "sellable_at_submit": 500,
        "already_settled": True,
    }
    r2 = {
        "order_id": "S1",
        "fill_id": "f2",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 300,
        "fill_price": 10.0,
        "fee": 5.0,
        # intentionally omit sellable_at_submit
        "already_settled": False,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0}
    orders = [r2, r1, buy_b] if reverse_order else [r1, r2, buy_b]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_995.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400


@pytest.mark.parametrize("reverse_order", [False, True])
def test_z01b5_unsettled_cross_order_cap_still_enforced(reverse_order: bool) -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 300}, locked_holdings={})
    s1, s2 = _s1_and_s2(s1_settled=False, s2_settled=False)
    orders = [s2, s1] if reverse_order else [s1, s2]
    with pytest.raises(ValueError, match="(?i)unsettled|exceed"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=3_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


@pytest.mark.parametrize(
    "holdings,settled",
    [
        ({"A": 500}, False),
        ({}, True),
    ],
)
def test_z01b5_shared_batch_snapshot_still_rejects_cross_order_overfill(
    holdings: dict[str, int],
    settled: bool,
) -> None:
    account = SimpleNamespace(cash=0.0, holdings=holdings, locked_holdings={})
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
            "already_settled": settled,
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
            "already_settled": settled,
        },
    ]
    with pytest.raises(ValueError, match="(?i)exceed"):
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


def test_z01b5_all_permutations_invariant() -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    s1, s2 = _s1_and_s2(s1_settled=True, s2_settled=False)
    new_sell = {
        "order_id": "n1",
        "ticker": "A",
        "side": "SELL",
        "shares": 100,
        "limit_price": 10.0,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0}
    for perm in itertools.permutations([s1, s2, new_sell, buy_b]):
        out = round_to_lots_and_recheck_cash(
            [dict(x) for x in perm],
            account,
            nav=4_995.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )
        buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
        new_sells = [o for o in out if o.get("order_id") == "n1"]
        assert len(buys) == 1 and buys[0]["shares"] == 400
        assert new_sells == []
