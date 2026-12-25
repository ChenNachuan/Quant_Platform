"""Y03 counterexample: wire independent bottom-up attribution into formal write_attribution_report."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from ops import reporting as rep_mod
from ops.reporting import write_attribution_report
from research.cross_sectional_backtest import CrossSectionalBacktest
from research.ml.experiment import extract_actual_fills


def test_y03_formal_attribution_report_verifies_and_rejects_tampered_fee(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(rep_mod, "REPORTS_DIR", tmp_path)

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

        def on_rebalance(self, _d, _bars, _pos, _acct):
            return {"000001.SZ": 0.1}

    broker = SimBroker({"initial_cash": 100_000.0, "bars": bars, "risk": {}})
    bt = CrossSectionalBacktest(broker)
    results = bt.run(_Buy10PctOnce(), bars, dates, defer_fills=True)
    fills = extract_actual_fills(results, fee_model=FeeModel())
    bench = pd.Series([1.0, 1.005, 1.01], index=bt.nav_series.index)

    p_ret = bt.nav_series.pct_change().dropna().tolist()
    b_ret = bench.pct_change().dropna().tolist()
    weights = pd.DataFrame(
        {"date": dates[1:], "ticker": ["000001.SZ", "000001.SZ"], "weight": [0.1, 0.1]}
    )
    factor_returns = pd.DataFrame(
        {"date": dates[1:], "factor_name": ["f1", "f1"], "factor_return": [0.01, 0.02]}
    )
    factor_exposures = pd.DataFrame(
        {
            "date": dates[1:],
            "ticker": ["000001.SZ", "000001.SZ"],
            "f1": [1.0, 1.0],
        }
    )

    report_path = write_attribution_report(
        "transalpha",
        "2025Q1",
        p_ret,
        b_ret,
        weights=weights,
        factor_returns=factor_returns,
        factor_exposures=factor_exposures,
        nav=bt.nav_series,
        benchmark_nav=bench,
        bars=bars,
        fills=fills,
        raise_on_mismatch=True,
    )
    text = Path(report_path).read_text(encoding="utf-8")
    assert "verified | True" in text

    tampered_fills = fills.copy()
    tampered_fills.iloc[0, tampered_fills.columns.get_loc("fee")] += 1.0
    with pytest.raises(ValueError, match="mismatch"):
        write_attribution_report(
            "transalpha",
            "2025Q1_tampered",
            p_ret,
            b_ret,
            weights=weights,
            factor_returns=factor_returns,
            factor_exposures=factor_exposures,
            nav=bt.nav_series,
            benchmark_nav=bench,
            bars=bars,
            fills=tampered_fills,
            raise_on_mismatch=True,
        )
