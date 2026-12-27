"""Z01-B6 counterexamples and regression tests: symmetric fill fact merging."""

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


@pytest.mark.parametrize("fee_key", ["fee", "commission"])
@pytest.mark.parametrize("brief_first", [True, False])
def test_z01b6_1_brief_missing_fee_plus_full_fee_30_approves_400(
    fee_key: str,
    brief_first: bool,
) -> None:
    account = SimpleNamespace(cash=25.0, holdings={"A": 500}, locked_holdings={})
    brief = {
        "order_id": "s1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "fill_price": 10.0,
    }
    full = {
        **brief,
        fee_key: 30.0,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 500, "limit_price": 10.0}
    orders = [brief, full, buy_b] if brief_first else [full, brief, buy_b]

    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_025.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400, (
        f"fee_key={fee_key} brief_first={brief_first} got {buys}"
    )


@pytest.mark.parametrize("brief_has_fill_id", [True, False])
def test_z01b6_2_mixed_settlement_brief_and_full_all_permutations(
    brief_has_fill_id: bool,
) -> None:
    account = SimpleNamespace(cash=1995.0, holdings={"A": 300}, locked_holdings={})
    settled_1 = {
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
    }
    brief_2 = {
        "order_id": "s1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "cumulative_filled_shares": 500,
        "already_settled": False,
    }
    if brief_has_fill_id:
        brief_2["fill_id"] = "f2"
    full_2 = {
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
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 400, "limit_price": 10.0}
    for perm in itertools.permutations([settled_1, brief_2, full_2, buy_b]):
        out = round_to_lots_and_recheck_cash(
            [dict(x) for x in perm],
            account,
            nav=4_995.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
            submission_sellable={"A": 500},
        )
        buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
        assert len(buys) == 1 and buys[0]["shares"] == 400, f"got {buys}"


def test_z01b6_3_single_report_conflicting_fee_and_commission_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    bad = {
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
        "commission": 10.0,
    }
    with pytest.raises(ValueError, match="(?i)conflict|fee|commission"):
        round_to_lots_and_recheck_cash(
            [bad],
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b6_3_two_reports_conflicting_fee_and_commission_raises() -> None:
    account = SimpleNamespace(cash=0.0, holdings={"A": 500}, locked_holdings={})
    r1 = {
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
    }
    r2 = {
        "order_id": "s1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "fill_price": 10.0,
        "commission": 10.0,
    }
    with pytest.raises(ValueError, match="(?i)conflict|fee"):
        round_to_lots_and_recheck_cash(
            [r1, r2],
            account,
            nav=5_000.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
        )


def test_z01b6_3_two_reports_matching_fee_and_commission_merge_cleanly() -> None:
    account = SimpleNamespace(cash=25.0, holdings={"A": 500}, locked_holdings={})
    r1 = {
        "order_id": "s1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "fill_price": 10.0,
        "fee": 30.0,
    }
    r2 = {
        "order_id": "s1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "fill_price": 10.0,
        "commission": 30.0,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 500, "limit_price": 10.0}
    out = round_to_lots_and_recheck_cash(
        [r1, r2, buy_b],
        account,
        nav=5_025.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400


@pytest.mark.parametrize("brief_first", [True, False])
def test_z01b6_3_brief_settled_plus_full_unsettled_keeps_settled_and_fee(
    brief_first: bool,
) -> None:
    account = SimpleNamespace(cash=4970.0, holdings={}, locked_holdings={})
    brief = {
        "order_id": "s1",
        "fill_id": "f1",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "fill_price": 10.0,
        "already_settled": True,
    }
    full = {
        **brief,
        "fee": 30.0,
        "already_settled": False,
    }
    buy_b = {"ticker": "B", "side": "BUY", "shares": 500, "limit_price": 10.0}
    orders = [brief, full, buy_b] if brief_first else [full, brief, buy_b]
    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=4_970.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(buys) == 1 and buys[0]["shares"] == 400
    sells = [o for o in out if o["side"] == "SELL"]
    assert len(sells) == 1
    assert sells[0]["already_settled"] is True
    assert sells[0]["fee"] == pytest.approx(30.0)


def _three_way_reports(
    *,
    a_settled: bool = False,
    b_settled: bool = False,
    c_settled: bool = False,
) -> tuple[dict, dict, dict]:
    rep_a = {
        "order_id": "s",
        "fill_id": "2",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "fill_price": 10.0,
        "already_settled": a_settled,
    }
    rep_b = {
        "order_id": "s",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "cumulative_filled_shares": 500,
        "fill_price": 10.0,
        "already_settled": b_settled,
    }
    rep_c = {
        "order_id": "s",
        "fill_id": "2",
        "ticker": "A",
        "side": "SELL",
        "shares": 500,
        "limit_price": 10.0,
        "status": "FILLED",
        "filled_shares": 500,
        "cumulative_filled_shares": 500,
        "fill_price": 10.0,
        "fee": 30.0,
        "already_settled": c_settled,
    }
    return rep_a, rep_b, rep_c


@pytest.mark.parametrize("perm", list(itertools.permutations(["A", "B", "C"])))
def test_z01b6_three_way_complementary_unsettled_all_permutations(
    perm: tuple[str, str, str],
) -> None:
    account = SimpleNamespace(cash=25.0, holdings={"A": 500}, locked_holdings={})
    rep_a, rep_b, rep_c = _three_way_reports()
    by_label = {"A": rep_a, "B": rep_b, "C": rep_c}
    buy_b = {"ticker": "B", "side": "BUY", "shares": 500, "limit_price": 10.0}
    orders = [dict(by_label[k]) for k in perm] + [buy_b]

    out = round_to_lots_and_recheck_cash(
        orders,
        account,
        nav=5_025.0,
        bars=_bars(),
        asof="2024-01-02",
        fee_model=FeeModel(),
        confirmed_cash_only=True,
        submission_sellable={"A": 500},
    )
    sells = [o for o in out if o["side"] == "SELL"]
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(sells) == 1, f"perm={perm} sells={sells}"
    assert sells[0]["fee"] == pytest.approx(30.0)
    assert sells[0]["fill_id"] == "2"
    assert sells[0]["cumulative_filled_shares"] == pytest.approx(500.0)
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"perm={perm} buys={buys}"


@pytest.mark.parametrize("perm", list(itertools.permutations(["A", "B", "C"])))
@pytest.mark.parametrize("settled_mode", ["one_settled", "all_settled"])
def test_z01b6_three_way_complementary_settled_replay_all_permutations(
    perm: tuple[str, str, str],
    settled_mode: str,
) -> None:
    account = SimpleNamespace(cash=4995.0, holdings={}, locked_holdings={})
    if settled_mode == "one_settled":
        rep_a, rep_b, rep_c = _three_way_reports(a_settled=True)
    else:
        rep_a, rep_b, rep_c = _three_way_reports(
            a_settled=True, b_settled=True, c_settled=True
        )
    by_label = {"A": rep_a, "B": rep_b, "C": rep_c}
    buy_b = {"ticker": "B", "side": "BUY", "shares": 500, "limit_price": 10.0}
    orders = [dict(by_label[k]) for k in perm] + [buy_b]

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
    sells = [o for o in out if o["side"] == "SELL"]
    buys = [o for o in out if o["side"] == "BUY" and o["ticker"] == "B"]
    assert len(sells) == 1, f"perm={perm} sells={sells}"
    assert sells[0]["already_settled"] is True
    assert sells[0]["fee"] == pytest.approx(30.0)
    assert len(buys) == 1 and buys[0]["shares"] == 400, f"perm={perm} buys={buys}"


@pytest.mark.parametrize("perm", list(itertools.permutations(["A", "B", "C"])))
@pytest.mark.parametrize(
    "conflict_field,conflict_val",
    [("fill_price", 11.0), ("commission", 30.0)],
)
def test_z01b6_three_way_bridged_conflict_raises_all_permutations(
    perm: tuple[str, str, str],
    conflict_field: str,
    conflict_val: float,
) -> None:
    account = SimpleNamespace(cash=25.0, holdings={"A": 500}, locked_holdings={})
    rep_a, rep_b, rep_c = _three_way_reports()
    if conflict_field == "commission":
        rep_a["fee"] = 5.0
    rep_b[conflict_field] = conflict_val
    by_label = {"A": rep_a, "B": rep_b, "C": rep_c}
    orders = [dict(by_label[k]) for k in perm]

    with pytest.raises(ValueError, match="(?i)conflict"):
        round_to_lots_and_recheck_cash(
            orders,
            account,
            nav=5_025.0,
            bars=_bars(),
            asof="2024-01-02",
            fee_model=FeeModel(),
            confirmed_cash_only=True,
            submission_sellable={"A": 500},
        )
