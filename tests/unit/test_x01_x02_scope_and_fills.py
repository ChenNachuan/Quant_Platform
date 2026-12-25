"""X01 & X02 counterexamples: holdout upper bound, real fill_date/fee, and target digest."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from research.cross_sectional_backtest import CrossSectionalBacktest
from research.ml.experiment import (
    compute_data_snapshot_digest,
    extract_actual_fills,
    run_model_family_comparison,
)
from tests.unit.test_v01_experiment_store import _synthetic_panel_and_bars


def test_x01_comparison_respects_test_end_upper_bound(tmp_path: Path) -> None:
    """Counterexample: test_end='2024-02-15' must cap scores/targets/nav at 2024-02-15."""
    panel, features, bars = _synthetic_panel_and_bars()
    report = run_model_family_comparison(
        panel,
        bars,
        store_dir=tmp_path / "x01_runs",
        families={"BASE": features},
        models=("linear",),
        train_end="2024-02-01",
        val_start="2024-02-02",
        val_end="2024-02-12",
        test_start="2024-02-13",
        test_end="2024-02-15",
        split_tag="holdout",
        holdout_id="x01_ho",
    )
    run_dir = Path(report["runs"][0]["run_dir"])
    scores = pd.read_parquet(run_dir / "scores.parquet")
    nav = pd.read_parquet(run_dir / "nav.parquet")
    assert pd.to_datetime(scores["date"]).max() <= pd.Timestamp("2024-02-15")
    assert pd.to_datetime(nav["date"]).max() <= pd.Timestamp("2024-02-15")
    assert len(scores) == 18  # 3 days * 6 tickers
    assert len(nav) == 3  # 3 trading days


def test_x02_extract_actual_fills_reads_outer_fill_date_and_real_fee() -> None:
    """Counterexample: 2024-01-02 decision, 2024-01-03 buy 1000@10 -> fill_date=01-03, fee=15.10."""
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ", "000001.SZ"],
            "open": [10.0, 10.0],
            "high": [10.0, 10.0],
            "low": [10.0, 10.0],
            "close": [10.0, 10.0],
            "volume": [1_000_000.0, 1_000_000.0],
        }
    )

    class _Weight10Pct:
        rebalance_freq = "daily"
        universe = ["000001.SZ"]

        def on_rebalance(self, _d, _bars, _pos, _acct):
            return {"000001.SZ": 0.1}

    broker = SimBroker({"initial_cash": 100_000.0, "bars": bars, "risk": {}})
    bt = CrossSectionalBacktest(broker)
    results = bt.run(_Weight10Pct(), bars, dates, defer_fills=True)
    fills = extract_actual_fills(results, fee_model=FeeModel())
    assert len(fills) == 1
    assert str(fills["decision_date"].iloc[0]) == "2024-01-02"
    assert str(fills["fill_date"].iloc[0]) == "2024-01-03"
    assert int(fills["shares"].iloc[0]) == 1000
    assert float(fills["fee"].iloc[0]) == pytest.approx(15.10, abs=1e-9)
    assert float(bt.nav_series.iloc[-1]) == pytest.approx(99984.90, abs=1e-9)


def test_x02_data_snapshot_digest_covers_target_and_label_available_at() -> None:
    """Counterexample: changing target or label_available_at must change snapshot digest."""
    panel, features, bars = _synthetic_panel_and_bars()
    d1 = compute_data_snapshot_digest(panel, bars, features, include_labels=True)
    p2 = panel.copy()
    p2["target"] = 42.0
    d2 = compute_data_snapshot_digest(p2, bars, features, include_labels=True)
    p3 = panel.copy()
    p3["label_available_at"] = pd.Timestamp("2099-01-01")
    d3 = compute_data_snapshot_digest(p3, bars, features, include_labels=True)
    assert d1 != d2
    assert d1 != d3

    # Feature-only prediction digest must remain invariant to future target mutations
    pred1 = compute_data_snapshot_digest(panel, bars, features, include_labels=False)
    pred2 = compute_data_snapshot_digest(p2, bars, features, include_labels=False)
    assert pred1 == pred2
