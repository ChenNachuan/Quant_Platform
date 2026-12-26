"""Z01-B7 counterexamples and regression tests: cumulative delta cash & snapshot-free mixed settlement."""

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


@pytest.mark.parametrize("reverse_order", [False, True])
def test_z01b7_1_non_strict_uses_recovered_delta_not_submitted_shares(
    reverse_order: bool,
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    r1 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "cumulative_filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
        "already_settled": True,
    }
    r2 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "cumulative_filled_shares": 500,
        "fill_price": 10.0,
        "fee": 5.0,
        "already_settled": False,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 700, "limit_price": 10.0}
    orders = [r2, r1, buy_b] if reverse_order else [r1, r2, buy_b]

    # Non-strict mode: must credit delta 300*10 - 5 = 2995 -> total cash 4990 -> B=400 (NOT 600!)
    out_ns = round_to_lots_and_recheck_cash(
        [dict(x) for x in orders],
        account,
        nav=4_995.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=False,
        submission_sellable={"A": 500},
    )
    buys_ns = [o for o in out_ns if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys_ns) == 1 and buys_ns[0]["shares"] == 400, f"got {buys_ns}"

    # Strict mode (Y02 guard): R2 lacks explicit filled_shares -> cash stays 1995 -> B=100!
    out_s = round_to_lots_and_recheck_cash(
        [dict(x) for x in orders],
        account,
        nav=4_995.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    buys_s = [o for o in out_s if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys_s) == 1 and buys_s[0]["shares"] == 100, f"got {buys_s}"


@pytest.mark.parametrize("explicit_filled", [False, True])
@pytest.mark.parametrize("reverse_order", [False, True])
def test_z01b7_2_snapshot_free_mixed_settlement_allows_valid_and_blocks_new_sell(
    explicit_filled: bool,
    reverse_order: bool,
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    r1 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "PARTIAL",
        "cumulative_filled_shares": 200,
        "fill_price": 10.0,
        "fee": 5.0,
        "already_settled": True,
    }
    r2 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "cumulative_filled_shares": 500,
        "fill_price": 10.0,
        "fee": 5.0,
        "already_settled": False,
    }
    if explicit_filled:
        r1["filled_shares"] = 200
        r2["filled_shares"] = 300
    new_sell = {
        "order_id": "n1",
        "ticker": "A",
        "side": "SELL",
        "shares": 100,
        "limit_price": 10.0,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 700, "limit_price": 10.0}
    orders = [r2, r1, new_sell, buy_b] if reverse_order else [r1, r2, new_sell, buy_b]

    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_995.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=explicit_filled,
    )
    assert [o for o in out if o.get("order_id") == "n1"] == []
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400


def test_z01b7_3_snapshot_free_abuse_still_rejected() -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    # Unsettled delta = 400 > current sellable 300 -> must raise ValueError
    with pytest.raises(ValueError, match="(?i)unsettled|exceed"):
        round_to_lots_and_recheck_cash(
            [
                {
                    "order_id": "s1",
                    "ticker": "A",
                    "side": "SELL",
                    "shares": 600,
                    "limit_price": 10.0,
                    "status": "PARTIAL",
                    "cumulative_filled_shares": 200,
                    "fill_price": 10.0,
                    "fee": 5.0,
                    "already_settled": True,
                },
                {
                    "order_id": "s1",
                    "ticker": "A",
                    "side": "SELL",
                    "shares": 600,
                    "limit_price": 10.0,
                    "status": "FILLED",
                    "cumulative_filled_shares": 600,
                    "fill_price": 10.0,
                    "fee": 5.0,
                    "already_settled": False,
                },
            ],
            account,
            nav=4_995.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=False,
        )

    # cum=500 > submitted shares=400 -> must raise ValueError
    with pytest.raises(ValueError, match="(?i)exceed"):
        round_to_lots_and_recheck_cash(
            [
                {
                    "order_id": "s1",
                    "ticker": "A",
                    "side": "SELL",
                    "shares": 400,
                    "limit_price": 10.0,
                    "status": "PARTIAL",
                    "cumulative_filled_shares": 200,
                    "fill_price": 10.0,
                    "fee": 5.0,
                    "already_settled": True,
                },
                {
                    "order_id": "s1",
                    "ticker": "A",
                    "side": "SELL",
                    "shares": 400,
                    "limit_price": 10.0,
                    "status": "FILLED",
                    "cumulative_filled_shares": 500,
                    "fill_price": 10.0,
                    "fee": 5.0,
                    "already_settled": False,
                },
            ],
            account,
            nav=4_995.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=False,
        )


def test_z01b7_3_snapshot_free_all_settled_zero_holdings_no_double_cash() -> None:
    account = SimpleNamespace(cash=4990.0, holdings={}, locked_holdings={})
    orders = [
        {
            "order_id": "s1",
            "ticker": "A",
            "side": "SELL",
            "shares": 500,
            "limit_price": 10.0,
            "status": "FILLED",
            "cumulative_filled_shares": 500,
            "fill_price": 10.0,
            "fee": 10.0,
            "already_settled": True,
        },
        {"ticker": "B", "side": "BUY", "shares": 600, "limit_price": 10.0},
    ]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_990.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=False,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400
