"""V01 counterexample and integration test: train.main must not overwrite experiments."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd

from strategies.stock.transalpha import train as train_mod
from strategies.stock.transalpha.config import ExperimentConfig


def _synthetic_panel_and_bars() -> tuple[pd.DataFrame, list[str], pd.DataFrame]:
    rng = np.random.default_rng(7)
    start = date(2024, 1, 2)
    dates = []
    d = start
    while len(dates) < 40:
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
    features = ["f1", "f2", "f3"]

    bar_rows = []
    panel_rows = []
    for idx, dt in enumerate(dates):
        for t_idx, t in enumerate(tickers):
            base = 10.0 + 0.05 * idx + 0.2 * t_idx
            o = base + rng.normal(0, 0.05)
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
    # Build forward-open labels via official labeling helper
    from research.labeling import build_forward_open_labels

    labels = build_forward_open_labels(bars, calendar=dates)
    for dt in dates:
        for t in tickers:
            panel_rows.append(
                {
                    "date": pd.Timestamp(dt),
                    "ticker": t,
                    "f1": float(rng.normal()),
                    "f2": float(rng.normal()),
                    "f3": float(rng.normal()),
                }
            )
    panel = pd.DataFrame(panel_rows)
    labels["date"] = pd.to_datetime(labels["date"])
    panel = panel.merge(labels, on=["date", "ticker"], how="left")
    return panel, features, bars


def test_v01_train_main_does_not_overwrite_same_experiment_id(
    tmp_path: Path, monkeypatch
) -> None:
    """Counterexample: running train.main twice with same experiment-id must keep both runs."""
    panel, features, bars = _synthetic_panel_and_bars()
    monkeypatch.chdir(tmp_path)

    cfg = ExperimentConfig(
        mode="full_16f",
        seq_len=3,
        d_model=8,
        epochs=1,
        top_k=2,
        buffer_k=4,
    )
    # Patch property/split bounds for compact synthetic window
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
            ["--experiment-id", "same_exp", "--store-dir", str(tmp_path / "runs")]
        )
        train_mod.main(
            ["--experiment-id", "same_exp", "--store-dir", str(tmp_path / "runs")]
        )

    run_root = tmp_path / "runs"
    manifests = list(run_root.rglob("manifest.json"))
    assert len(manifests) == 2
    for m_path in manifests:
        run_dir = m_path.parent
        assert (run_dir / "effective_config.json").is_file()
        assert (run_dir / "scores.parquet").is_file()
        assert (run_dir / "fills.parquet").is_file()
        assert (run_dir / "nav.parquet").is_file()
        assert (run_dir / "diagnostics.json").is_file()
        scores = pd.read_parquet(run_dir / "scores.parquet")
        nav = pd.read_parquet(run_dir / "nav.parquet")
        assert not scores.empty
        assert not nav.empty
