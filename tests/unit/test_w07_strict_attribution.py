"""W07 counterexamples: reject missing sources, duplicate dates, and NaN PnL components."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from ops.reporting import reconcile_attribution_with_nav


def test_w07_no_independent_source_rejected_or_unverified() -> None:
    """Counterexample 1: missing daily_records & gross_pnl must NOT return verified error=0."""
    dates = pd.bdate_range("2025-01-02", periods=2).date
    nav = pd.Series([100.0, 105.0], index=dates)
    bench = pd.Series([100.0, 101.0], index=dates)

    with pytest.raises(ValueError, match="independent"):
        reconcile_attribution_with_nav(
            nav, bench, total_fees=0.0, raise_on_mismatch=True
        )

    rec = reconcile_attribution_with_nav(
        nav, bench, total_fees=0.0, raise_on_mismatch=False
    )
    assert rec["verified"] is False
    assert np.isnan(rec["reconciliation_error"])


def test_w07_duplicate_conflicting_daily_records_rejected() -> None:
    """Counterexample 2: two conflicting records on same date (99 vs 5) must raise."""
    dates = pd.bdate_range("2025-01-02", periods=2).date
    nav = pd.Series([100.0, 105.0], index=dates)
    bench = pd.Series([100.0, 101.0], index=dates)

    dup_records = [
        {
            "date": dates[1],
            "holdings_pnl": 0.0,
            "trade_pnl": 99.0,
            "fees": 0.0,
            "ca_cash": 0.0,
        },
        {
            "date": dates[1],
            "holdings_pnl": 0.0,
            "trade_pnl": 5.0,
            "fees": 0.0,
            "ca_cash": 0.0,
        },
    ]
    with pytest.raises(ValueError, match="Duplicate"):
        reconcile_attribution_with_nav(
            nav, bench, daily_records=dup_records, raise_on_mismatch=True
        )


def test_w07_non_finite_trade_pnl_rejected() -> None:
    """Counterexample 3: trade_pnl=NaN must raise ValueError instead of silent NaN."""
    dates = pd.bdate_range("2025-01-02", periods=2).date
    nav = pd.Series([100.0, 105.0], index=dates)
    bench = pd.Series([100.0, 101.0], index=dates)

    nan_records = [
        {
            "date": dates[1],
            "holdings_pnl": 0.0,
            "trade_pnl": float("nan"),
            "fees": 0.0,
            "ca_cash": 0.0,
        },
    ]
    with pytest.raises(ValueError, match="finite"):
        reconcile_attribution_with_nav(
            nav, bench, daily_records=nan_records, raise_on_mismatch=True
        )
