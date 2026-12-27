"""R01 & R02 counterexample tests: formal panel label metadata, fail-fast maturity, and WF data fingerprints."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from strategies.stock.transalpha.config import ExperimentConfig
from strategies.stock.transalpha.train import (
    _filter_mature_labeled_rows,
    _load_experiment_panel,
    run_walk_forward_transalpha,
    train_lightgbm_baseline,
)


def _write_synthetic_quant_root(
    root: Path, dates: list[pd.Timestamp], tickers: list[str]
) -> None:
    cal_dir = root / "asset" / "cn_calendar"
    cal_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"cal_date": dates, "is_open": [True] * len(dates)}).to_parquet(
        cal_dir / "sse.parquet", index=False
    )

    bars_dir = root / "asset" / "cn_stock_bars_daily"
    bars_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(11)
    for d in dates:
        ds = d.strftime("%Y-%m-%d")
        rows = []
        for tk in tickers:
            px = float(10.0 + rng.uniform(-0.5, 0.5))
            rows.append(
                {
                    "trade_date": d,
                    "ticker": tk,
                    "open": px,
                    "high": px * 1.02,
                    "low": px * 0.98,
                    "close": px * 1.005,
                    "volume": 100_000.0,
                    "amount": 1_000_000.0,
                    "adjfactor": 1.0,
                }
            )
        pd.DataFrame(rows).to_parquet(bars_dir / f"{ds}.parquet", index=False)

    # Write one factor (v1.0) matching config.feature_names
    for fname in ExperimentConfig(mode="full_16f").feature_names:
        fdir = root / "factors" / "daily" / fname / "v1.0"
        fdir.mkdir(parents=True, exist_ok=True)
        rows = [
            {"date": d, "ticker": tk, fname: float(rng.normal())}
            for d in dates
            for tk in tickers
        ]
        pd.DataFrame(rows).to_parquet(fdir / "2025.parquet", index=False)


def test_r01_load_experiment_panel_preserves_label_metadata_and_calendar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from core.config import use_data_root

    dates = list(pd.bdate_range("2025-01-02", periods=6))
    tickers = ["000001.SZ", "000002.SZ"]
    _write_synthetic_quant_root(tmp_path, dates, tickers)

    cfg = ExperimentConfig(mode="full_16f")
    with use_data_root(tmp_path):
        panel, _, _ = _load_experiment_panel(cfg)
    for col in (
        "decision_time",
        "entry_time",
        "label_end_time",
        "label_available_at",
        "label_status",
        "target",
    ):
        assert col in panel.columns

    # On 2025-01-07 (fit_cutoff), labels for 2025-01-06 (end 2025-01-08) and 2025-01-07 (end 2025-01-09)
    # are NOT mature yet -> must be excluded when fitting at 2025-01-07!
    fit_rows = panel.loc[
        panel["date"].isin(pd.to_datetime(["2025-01-06", "2025-01-07"]))
    ]
    mature = _filter_mature_labeled_rows(
        fit_rows,
        "target",
        fit_cutoff=pd.Timestamp("2025-01-07"),
        require_maturity_metadata=True,
    )
    assert len(mature) == 0


def test_r01_formal_mode_fails_fast_without_maturity_metadata() -> None:
    df = pd.DataFrame(
        {
            "date": pd.bdate_range("2025-01-02", periods=4),
            "ticker": ["000001.SZ"] * 4,
            "f1": [0.1, 0.2, 0.3, 0.4],
            "target": [0.01, 0.02, 0.03, 0.04],
        }
    )
    with pytest.raises(ValueError, match="label_available_at"):
        train_lightgbm_baseline(
            df,
            ["f1"],
            train_end="2025-01-03",
            require_maturity_metadata=True,
        )


def test_r02_wf_cache_invalidates_on_same_shape_feature_mutation(
    tmp_path: Path,
) -> None:
    rng = np.random.default_rng(7)
    dates = pd.bdate_range("2020-01-02", periods=320)
    rows = []
    for d in dates:
        for i in range(6):
            f1 = float(rng.normal())
            f2 = float(rng.normal())
            rows.append((d, f"{i + 1:06d}.SZ", f1, f2, 0.02 * f1 - 0.01 * f2))
    panel = pd.DataFrame(rows, columns=["date", "ticker", "f1", "f2", "target"])

    cache_dir = tmp_path / "wf_cache"
    kwargs = dict(
        train_years=1,
        step_months=6,
        val_days=10,
        purge_days=2,
        seq_len=3,
        d_model=8,
        epochs=1,
        random_state=7,
        fold_cache_dir=cache_dir,
    )
    res_orig = run_walk_forward_transalpha(panel, ["f1", "f2"], **kwargs)

    # Mutate f1 values while keeping exact same shape, columns, dates, and hyperparameters!
    mutated = panel.copy()
    mutated["f1"] = -mutated["f1"] * 3.0
    res_mut_cached = run_walk_forward_transalpha(mutated, ["f1", "f2"], **kwargs)
    res_mut_nocache = run_walk_forward_transalpha(
        mutated,
        ["f1", "f2"],
        **{k: v for k, v in kwargs.items() if k != "fold_cache_dir"},
    )
    # Cached run after mutation must NOT return stale res_orig, and must match uncached run!
    assert not np.allclose(
        res_orig["score"].to_numpy(), res_mut_cached["score"].to_numpy(), atol=1e-6
    )
    pd.testing.assert_frame_equal(res_mut_cached, res_mut_nocache)
