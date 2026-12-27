"""Z01-B4 counterexamples and regression tests: cumulative-only sell fill occupancy."""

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


@pytest.mark.parametrize("new_first", [False, True])
@pytest.mark.parametrize("use_snapshot", [False, True])
@pytest.mark.parametrize(
    "holdings,locked",
    [
        ({"A": 500}, {}),
        ({"A": 600}, {"A": 100}),
    ],
)
def test_z01b4_cumulative_only_fill_blocks_new_sell_and_keeps_y02_cash_guard(
    new_first: bool,
    use_snapshot: bool,
    holdings: dict[str, int],
    locked: dict[str, int],
) -> None:
    account = SimpleNamespace(cash=0.0, holdings=holdings, locked_holdings=locked)
    cum_fill = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "cumulative_filled_shares": 500,
        "fill_price": 10.0,
        "already_settled": False,
    }
    new_sell = {
        "order_id": "n1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0}
    orders = [new_sell, cum_fill, buy_b] if new_first else [cum_fill, new_sell, buy_b]
    snap = {"A": 500} if use_snapshot else None

    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable=snap,
    )
    new_sells = [o for o in out if o.get("order_id") == "n1"]
    assert new_sells == [], (
        f"cumulative-only fill failed to occupy sellable quota: {new_sells}"
    )
    # Y02 guard: missing explicit filled_shares must NOT credit buy cash.
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert buys == [], f"cumulative-only fill without filled_shares funded buy: {buys}"


@pytest.mark.parametrize(
    "milestones",
    [
        [200, 500],
        [500, 200],
        [200, 200, 500],  # duplicate replay
    ],
)
def test_z01b4_multi_milestone_cumulative_only_and_replay(
    milestones: list[int],
) -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED" if m == 500 else "PARTIAL",
            "cumulative_filled_shares": m,
            "fill_price": 10.0,
            "already_settled": False,
        }
        for m in milestones
    ]
    orders.append(
        {
            "order_id": "n1",
            "ticker": "A",
            "side": "SELL",
            "shares": 200,
            "limit_price": 10.0,
        }
    )
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_000.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    assert [o for o in out if o.get("order_id") == "n1"] == []


@pytest.mark.parametrize("reverse_order", [False, True])
def test_z01b4_mixed_settlement_cumulative_only_milestones(
    reverse_order: bool,
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    m1 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "cumulative_filled_shares": 200,
        "fill_price": 10.0,
        "already_settled": True,
    }
    m2 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "cumulative_filled_shares": 500,
        "fill_price": 10.0,
        "already_settled": False,
    }
    new_sell = {
        "order_id": "n1",
        "ticker": "A",
        "side": "SELL",
        "shares": 100,
        "limit_price": 10.0,
    }
    orders = [m2, m1, new_sell] if reverse_order else [m1, m2, new_sell]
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
    assert [o for o in out if o.get("order_id") == "n1"] == []


def test_z01b4_non_monotonic_settlement_on_cumulative_only_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "cumulative_filled_shares": 200,
            "fill_price": 10.0,
            "already_settled": False,
        },
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "cumulative_filled_shares": 500,
            "fill_price": 10.0,
            "already_settled": True,
        },
    ]
    with pytest.raises(ValueError, match="(?i)monotonic|ambiguous|settlement"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b4_mixing_incremental_only_and_cumulative_only_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "filled_shares": 200,
            "fill_price": 10.0,
            "already_settled": False,
        },
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "cumulative_filled_shares": 500,
            "fill_price": 10.0,
            "already_settled": False,
        },
    ]
    with pytest.raises(ValueError, match="(?i)combine|incremental|cumulative"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


@pytest.mark.parametrize("bad_cum", [-100, float("nan"), float("inf")])
def test_z01b4_negative_or_non_finite_cumulative_raises(bad_cum: float) -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "cumulative_filled_shares": bad_cum,
            "fill_price": 10.0,
            "already_settled": False,
        }
    ]
    with pytest.raises(ValueError, match="(?i)invalid|cumulative|exceed"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b4_distinct_fill_ids_same_cumulative_without_increment_raises() -> None:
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
            "cumulative_filled_shares": 200,
            "fill_price": 10.0,
            "already_settled": False,
        },
        {
            "order_id": "s1",
            "fill_id": "f2",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "PARTIAL",
            "cumulative_filled_shares": 200,
            "fill_price": 10.0,
            "already_settled": False,
        },
    ]
    with pytest.raises(ValueError, match="(?i)recover|duplicate|non-increasing"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )
