"""V02 counterexamples and tests for range-keyed HoldoutGuard and model-family comparison."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from research.ml.experiment import HoldoutGuard
from strategies.stock.transalpha import train as train_mod
from strategies.stock.transalpha.config import ExperimentConfig


def test_v02_holdout_guard_blocks_same_date_range_even_with_new_id(
    tmp_path: Path,
) -> None:
    """Counterexample: changing holdout_id on the same (start, end) range must still fail."""
    guard = HoldoutGuard(tmp_path)
    guard.claim_evaluation(
        "holdout_a", start="2026-07-01", end="2026-11-27", run_id="run_1"
    )
    with pytest.raises(RuntimeError, match="Holdout"):
        guard.claim_evaluation(
            "holdout_b_renamed", start="2026-07-01", end="2026-11-27", run_id="run_2"
        )


def test_v02_train_main_enforces_holdout_guard(tmp_path: Path, monkeypatch) -> None:
    """Integration: train.main with --split-tag holdout blocks second evaluation."""
    from tests.unit.test_v01_experiment_store import _synthetic_panel_and_bars

    panel, features, bars = _synthetic_panel_and_bars()
    monkeypatch.chdir(tmp_path)
    cfg = ExperimentConfig(
        mode="full_16f", seq_len=3, d_model=8, epochs=1, top_k=2, buffer_k=4
    )
    monkeypatch.setattr(
        ExperimentConfig, "train_start", property(lambda self: "2024-01-02")
    )
    monkeypatch.setattr(
        ExperimentConfig, "train_end", property(lambda self: "2024-02-01")
    )
    monkeypatch.setattr(
        ExperimentConfig, "val_start", property(lambda self: "2024-02-02")
    )
    monkeypatch.setattr(
        ExperimentConfig, "val_end", property(lambda self: "2024-02-12")
    )
    monkeypatch.setattr(
        ExperimentConfig, "test_start", property(lambda self: "2024-02-13")
    )
    monkeypatch.setattr(
        ExperimentConfig, "test_end", property(lambda self: "2024-02-26")
    )

    with (
        patch.object(
            train_mod, "_load_experiment_panel", return_value=(panel, features, bars)
        ),
        patch.object(train_mod, "ExperimentConfig", return_value=cfg),
    ):
        train_mod.main(
            [
                "--experiment-id",
                "ho1",
                "--store-dir",
                str(tmp_path / "runs"),
                "--split-tag",
                "holdout",
                "--holdout-id",
                "h1",
            ]
        )
        with pytest.raises(RuntimeError, match="Holdout"):
            train_mod.main(
                [
                    "--experiment-id",
                    "ho2",
                    "--store-dir",
                    str(tmp_path / "runs"),
                    "--split-tag",
                    "holdout",
                    "--holdout-id",
                    "h2_renamed",
                ]
            )


def test_v02_model_family_comparison_pipeline(tmp_path: Path) -> None:
    """Executable comparison across Linear/LightGBM/TransAlpha and 4 feature families."""
    from research.labeling import build_forward_open_labels
    from research.ml.experiment import run_model_family_comparison

    rng = np.random.default_rng(7)
    dates = []
    d = date(2024, 1, 2)
    while len(dates) < 35:
        if d.weekday() < 5:
            dates.append(d)
        d += timedelta(days=1)
    tickers = [
        "000001.SZ",
        "000002.SZ",
        "600000.SH",
        "600036.SH",
        "000651.SZ",
        "000333.SZ",
    ]
    bar_rows = []
    for idx, dt in enumerate(dates):
        for t_idx, t in enumerate(tickers):
            o = 10.0 + 0.05 * idx + 0.1 * t_idx + rng.normal(0, 0.05)
            c = o + rng.normal(0, 0.05)
            bar_rows.append(
                {
                    "date": dt,
                    "ticker": t,
                    "open": max(1.0, o),
                    "high": max(1.0, max(o, c) + 0.1),
                    "low": max(1.0, min(o, c) - 0.1),
                    "close": max(1.0, c),
                    "volume": 100000.0,
                    "amount": 1000000.0,
                    "adjfactor": 1.0,
                }
            )
    bars = pd.DataFrame(bar_rows)
    labels = build_forward_open_labels(bars, calendar=dates)
    labels["date"] = pd.to_datetime(labels["date"])

    rows = []
    for dt in dates:
        for t_idx, t in enumerate(tickers):
            rows.append(
                {
                    "date": pd.Timestamp(dt),
                    "ticker": t,
                    "f_base": float(rng.normal()),
                    "f_amqi": float(rng.normal()),
                    "f_lob": float(rng.normal()),
                    "f_trades": float(rng.normal()),
                    "industry": f"IND_{t_idx % 2}",
                    "ln_market_cap": 20.0 + t_idx * 0.2,
                }
            )
    panel = pd.DataFrame(rows).merge(labels, on=["date", "ticker"], how="left")

    families = {
        "BASE": ["f_base"],
        "BASE_AMQI": ["f_base", "f_amqi"],
        "BASE_LOB": ["f_base", "f_lob"],
        "BASE_TRADES": ["f_base", "f_trades"],
    }
    report = run_model_family_comparison(
        panel,
        bars,
        store_dir=tmp_path / "cmp_runs",
        families=families,
        models=("linear", "lightgbm", "transalpha"),
        train_end="2024-01-31",
        val_start="2024-02-01",
        val_end="2024-02-07",
        test_start="2024-02-08",
        seq_len=3,
        d_model=8,
        epochs=1,
        top_k=2,
        buffer_k=4,
    )
    assert len(report["runs"]) == 12
    assert len(report["paired_comparisons"]) > 0
    for run in report["runs"]:
        assert "coverage" in run["diagnostics"]
        assert "quantile_buckets" in run["diagnostics"]
        assert "portfolio_diagnostics" in run["diagnostics"]
