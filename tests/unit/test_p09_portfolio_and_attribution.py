"""P09 counterexamples and tests for constrained portfolio construction, lot-rounding recheck, and attribution."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from execution.fee_model import FeeModel
from execution.index_enhancement import (
    IndexEnhancementConfig,
    optimize_index_enhancement_weights,
)
from execution.ledger import Account


def test_p09_infeasible_constraints_do_not_silently_relax() -> None:
    """Counterexample: infeasible industry/turnover constraints must retain prev, not relax."""
    alpha = np.array([0.05, 0.04, 0.01, 0.01])
    w_bench = np.array([0.25, 0.25, 0.25, 0.25])
    # Previous portfolio is 100% in industry 0, but industry 0 benchmark is 50%.
    # With max_industry_dev=0.01 and max_turnover=0.05, moving from 1.00 to 0.51 requires
    # 0.49 one-way (0.98 two-way) turnover, which is strictly infeasible.
    w_prev = np.array([0.50, 0.50, 0.00, 0.00])
    industries = np.array([0, 0, 1, 1])
    cfg = IndexEnhancementConfig(
        max_industry_dev=0.01,
        max_mcap_dev=None,
        max_turnover=0.05,
        max_weight=0.60,
        max_active_weight=0.50,
    )
    w_out, status = optimize_index_enhancement_weights(
        alpha,
        w_bench,
        w_prev,
        industries=industries,
        config=cfg,
    )
    assert status == "infeasible_retained_prev"
    assert np.allclose(w_out, w_prev)


def test_p09_suspended_and_limit_up_separation() -> None:
    """Suspended positions are locked; limit-up allows selling but blocks buying."""
    alpha = np.array([0.10, 0.08, -0.05, 0.01])
    w_bench = np.array([0.25, 0.25, 0.25, 0.25])
    w_prev = np.array([0.20, 0.30, 0.30, 0.20])
    suspended = np.array([True, False, False, False])
    limit_up = np.array([False, True, False, False])  # cannot buy above 0.30, can sell

    cfg = IndexEnhancementConfig(
        max_industry_dev=None,
        max_mcap_dev=None,
        max_turnover=1.0,
        max_weight=0.50,
        max_active_weight=0.25,
    )
    w_out, status = optimize_index_enhancement_weights(
        alpha,
        w_bench,
        w_prev,
        suspended=suspended,
        limit_up=limit_up,
        config=cfg,
    )
    assert status == "optimal"
    assert w_out[0] == pytest.approx(0.20)  # suspended locked
    assert w_out[1] <= 0.30 + 1e-9  # limit-up cannot buy above prev


def test_p09_round_to_lots_and_recheck_cash_and_caps() -> None:
    """Counterexample: post-lot-rounding must recheck weight caps and cash+fees."""
    from execution.order_generation import round_to_lots_and_recheck_cash

    d = date(2025, 1, 2)
    bars = pd.DataFrame(
        {
            "date": [d, d],
            "ticker": ["000001.SZ", "000002.SZ"],
            "open": [10.0, 10.0],
            "close": [10.0, 10.0],
        }
    )
    acct = Account(account_id="test", cash=1500.0, total_asset=1500.0)
    orders = [
        {"ticker": "000001.SZ", "side": "BUY", "shares": 100, "limit_price": 10.0},
        {"ticker": "000002.SZ", "side": "BUY", "shares": 100, "limit_price": 10.0},
    ]
    checked = round_to_lots_and_recheck_cash(
        orders,
        acct,
        nav=1500.0,
        bars=bars,
        asof=d,
        fee_model=FeeModel(),
        max_weight=0.70,
        lot_size=100,
    )
    total_buy_cost = sum(
        o["shares"] * o["limit_price"]
        + FeeModel().compute("BUY", o["limit_price"], o["shares"], o["ticker"])
        for o in checked
        if o["side"] == "BUY"
    )
    assert total_buy_cost <= acct.cash + 1e-9
    for o in checked:
        assert o["shares"] % 100 == 0
        assert (o["shares"] * o["limit_price"]) / 1500.0 <= 0.70 + 1e-9


def test_p09_reconcile_attribution_with_nav() -> None:
    """Counterexample: attribution must reconcile exactly with P05 NAV series."""
    from ops.reporting import reconcile_attribution_with_nav

    dates = pd.bdate_range("2025-01-02", periods=5).date
    nav = pd.Series([10000.0, 10100.0, 10050.0, 10200.0, 10300.0], index=dates)
    bench = pd.Series([1.0, 1.005, 1.002, 1.010, 1.015], index=dates)
    rec = reconcile_attribution_with_nav(nav, bench, gross_pnl=325.0, total_fees=25.0)
    assert rec["net_cumulative_return"] == pytest.approx(0.03)
    assert rec["active_cumulative_return"] == pytest.approx(0.03 - 0.015)
    assert rec["reconciliation_error"] == pytest.approx(0.0, abs=1e-12)
