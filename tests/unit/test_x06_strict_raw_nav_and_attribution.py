"""X06 counterexamples: reject NaN/duplicate raw NAV before dropna & non-circular attribution."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from ops.reporting import reconcile_attribution_with_nav
from research.cross_sectional_backtest import CrossSectionalBacktest
from research.ml.experiment import extract_actual_fills


def test_x06_raw_nav_nan_and_duplicates_rejected_before_dropna() -> None:
    """Counterexample: NAV=[100, NaN, 105] must raise ValueError instead of verified=True."""
    dates = pd.bdate_range("2025-01-02", periods=3).date
    nav_nan = pd.Series([100.0, float("nan"), 105.0], index=dates)
    bench = pd.Series([100.0, 104.0, 105.0], index=dates)
    records = [
        {
            "date": dates[2],
            "holdings_pnl": 0.0,
            "trade_pnl": 5.0,
            "fees": 0.0,
            "ca_cash": 0.0,
        }
    ]
    with pytest.raises(ValueError, match="non-finite|missing"):
        reconcile_attribution_with_nav(
            nav_nan, bench, daily_records=records, raise_on_mismatch=True
        )

    nav_dup = pd.Series([100.0, 102.0, 105.0], index=[dates[0], dates[0], dates[2]])
    with pytest.raises(ValueError, match="Duplicate"):
        reconcile_attribution_with_nav(
            nav_dup, bench, daily_records=records, raise_on_mismatch=True
        )


def test_x06_independent_bottom_up_attribution_and_fee_tamper_fails() -> None:
    """Non-circular attribution from real holdings/fills/fees/closes; fee tamper must fail."""
    dates = [date(2025, 1, 2), date(2025, 1, 3), date(2025, 1, 6)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 3,
            "open": [10.0, 10.0, 10.5],
            "high": [10.2, 10.4, 10.8],
            "low": [9.8, 9.9, 10.2],
            "close": [10.0, 10.2, 10.6],
            "volume": [1_000_000.0] * 3,
        }
    )

    class _Buy10PctOnce:
        rebalance_freq = "daily"
        universe = ["000001.SZ"]

        def on_rebalance(self, d, _bars, _pos, _acct):
            return {"000001.SZ": 0.1} if d == dates[0] else {"000001.SZ": 0.1}

    broker = SimBroker({"initial_cash": 100_000.0, "bars": bars, "risk": {}})
    bt = CrossSectionalBacktest(broker)
    results = bt.run(_Buy10PctOnce(), bars, dates, defer_fills=True)
    fills = extract_actual_fills(results, fee_model=FeeModel())

    # Build INDEPENDENT daily_records from prev_positions, bars closes, and fills (never nav diff!)
    closes = dict(zip(bars["date"], bars["close"], strict=True))
    prev_shares = 0.0
    daily_records = []
    for idx in range(1, len(dates)):
        d = dates[idx]
        d_prev = dates[idx - 1]
        h_pnl = prev_shares * (closes[d] - closes[d_prev])
        day_fills = fills.loc[fills["fill_date"] == str(d)]
        t_pnl = 0.0
        day_fees = 0.0
        for row in day_fills.to_dict("records"):
            signed = row["shares"] if row["side"] == "BUY" else -row["shares"]
            t_pnl += signed * (closes[d] - row["price"])
            day_fees += row["fee"]
            prev_shares += signed
        daily_records.append(
            {
                "date": d,
                "holdings_pnl": h_pnl,
                "trade_pnl": t_pnl,
                "fees": day_fees,
                "ca_cash": 0.0,
            }
        )

    bench = pd.Series([1.0, 1.005, 1.01], index=bt.nav_series.index)
    rec = reconcile_attribution_with_nav(
        bt.nav_series, bench, daily_records=daily_records, raise_on_mismatch=True
    )
    assert rec["verified"] is True
    assert rec["reconciliation_error"] == pytest.approx(0.0, abs=1e-9)

    # Tampering fee by +1.0 MUST fail reconciliation
    tampered = [dict(r) for r in daily_records]
    tampered[0]["fees"] += 1.0
    with pytest.raises(ValueError, match="mismatch"):
        reconcile_attribution_with_nav(
            bt.nav_series, bench, daily_records=tampered, raise_on_mismatch=True
        )
