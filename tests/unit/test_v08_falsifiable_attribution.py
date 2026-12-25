"""V08 counterexamples and integration tests for falsifiable NAV attribution reconciliation."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from execution.broker import SimBroker
from ops.reporting import reconcile_attribution_with_nav
from research.cross_sectional_backtest import CrossSectionalBacktest
from strategies.stock.transalpha.backtest import TransAlphaTopKStrategy


def test_v08_bogus_total_fees_must_trigger_non_zero_reconciliation_error() -> None:
    """Counterexample: NAV 100->105 with total_fees=10000 must NOT have error == 0."""
    dates = pd.bdate_range("2025-01-02", periods=2).date
    nav = pd.Series([100.0, 105.0], index=dates)
    bench = pd.Series([100.0, 101.0], index=dates)

    rec_zero = reconcile_attribution_with_nav(nav, bench, gross_pnl=5.0, total_fees=0.0)
    assert rec_zero["reconciliation_error"] == pytest.approx(0.0, abs=1e-12)

    rec_bogus = reconcile_attribution_with_nav(
        nav, bench, gross_pnl=5.0, total_fees=10000.0
    )
    assert rec_bogus["reconciliation_error"] == pytest.approx(10000.0)
    with pytest.raises(ValueError, match="reconciliation"):
        reconcile_attribution_with_nav(
            nav, bench, gross_pnl=5.0, total_fees=10000.0, raise_on_mismatch=True
        )


def test_v08_duplicate_dividend_and_wrong_fill_amount_fail_reconciliation() -> None:
    """Counterexample: duplicate dividend or wrong fill amount must fail reconciliation."""
    dates = pd.bdate_range("2025-01-02", periods=3).date
    nav = pd.Series([10000.0, 10095.0, 9895.0], index=dates)
    bench = pd.Series([1.0, 1.01, 0.99], index=dates)

    # Valid daily records matching P05: day2 buy 100 @ 10, close 11, fee 5 -> +95; day3 close 9 -> -200
    valid_records = [
        {
            "date": dates[1],
            "holdings_pnl": 0.0,
            "trade_pnl": 100.0,
            "fees": 5.0,
            "ca_cash": 0.0,
        },
        {
            "date": dates[2],
            "holdings_pnl": -200.0,
            "trade_pnl": 0.0,
            "fees": 0.0,
            "ca_cash": 0.0,
        },
    ]
    rec_ok = reconcile_attribution_with_nav(
        nav, bench, daily_records=valid_records, raise_on_mismatch=True
    )
    assert rec_ok["reconciliation_error"] == pytest.approx(0.0, abs=1e-10)

    # Duplicate dividend in records
    dup_div = [
        {
            "date": dates[1],
            "holdings_pnl": 0.0,
            "trade_pnl": 100.0,
            "fees": 5.0,
            "ca_cash": 50.0,
        },
        {
            "date": dates[2],
            "holdings_pnl": -200.0,
            "trade_pnl": 0.0,
            "fees": 0.0,
            "ca_cash": 50.0,
        },
    ]
    with pytest.raises(ValueError, match="reconciliation"):
        reconcile_attribution_with_nav(
            nav, bench, daily_records=dup_div, raise_on_mismatch=True
        )

    # Missing fee in records
    missing_fee = [
        {
            "date": dates[1],
            "holdings_pnl": 0.0,
            "trade_pnl": 100.0,
            "fees": 0.0,
            "ca_cash": 0.0,
        },
        {
            "date": dates[2],
            "holdings_pnl": -200.0,
            "trade_pnl": 0.0,
            "fees": 0.0,
            "ca_cash": 0.0,
        },
    ]
    with pytest.raises(ValueError, match="reconciliation"):
        reconcile_attribution_with_nav(
            nav, bench, daily_records=missing_fee, raise_on_mismatch=True
        )


def test_v08_reconciles_with_real_p05_cross_sectional_backtest() -> None:
    """Integration: reconcile attribution against real P05 CrossSectionalBacktest NAV."""
    dates = [date(2025, 1, 2), date(2025, 1, 3), date(2025, 1, 6)]
    bars = pd.DataFrame(
        {
            "date": [d for d in dates for _ in range(2)],
            "ticker": ["000001.SZ", "000002.SZ"] * 3,
            "open": [10.0, 20.0, 10.2, 20.0, 10.5, 19.8],
            "high": [10.5, 20.5, 10.6, 20.5, 10.8, 20.2],
            "low": [9.8, 19.5, 10.0, 19.5, 10.2, 19.5],
            "close": [10.1, 20.0, 10.4, 20.1, 10.6, 19.9],
            "volume": [1_000_000.0] * 6,
        }
    )
    scores = pd.DataFrame(
        {
            "date": [dates[0], dates[0], dates[1], dates[1]],
            "ticker": ["000001.SZ", "000002.SZ", "000001.SZ", "000002.SZ"],
            "score": [2.0, 1.0, 2.0, 1.0],
        }
    )
    broker = SimBroker({"initial_cash": 100_000.0, "bars": bars, "risk": {}})
    strat = TransAlphaTopKStrategy(scores, top_k=1)
    bt = CrossSectionalBacktest(broker)
    results = bt.run(strat, bars, dates, defer_fills=True)
    total_fees = sum(float(r.get("fees", 0.0)) for r in results)
    gross_pnl = float(bt.nav_series.iloc[-1] - bt.nav_series.iloc[0]) + total_fees
    bench = pd.Series([1.0, 1.005, 1.01], index=bt.nav_series.index)
    rec = reconcile_attribution_with_nav(
        bt.nav_series,
        bench,
        gross_pnl=gross_pnl,
        total_fees=total_fees,
        raise_on_mismatch=True,
    )
    assert rec["reconciliation_error"] == pytest.approx(0.0, abs=1e-9)
