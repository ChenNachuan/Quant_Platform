"""P03 counterexample tests: fold isolation, rolling/expanding, purging, and cache keys."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from research.ml.walk_forward import build_walk_forward_folds
from strategies.stock.transalpha.train import run_walk_forward_transalpha


def _make_wf_panel(
    n_days: int = 900, n_tickers: int = 6, seed: int = 7
) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2020-01-02", periods=n_days)
    rows = []
    for d in dates:
        for i in range(n_tickers):
            f1 = float(rng.normal())
            f2 = float(rng.normal())
            f3 = float(rng.normal())
            target = 0.02 * f1 - 0.01 * f2 + float(rng.normal(0.0, 0.005))
            rows.append((d, f"{i + 1:06d}.SZ", f1, f2, f3, target))
    return pd.DataFrame(rows, columns=["date", "ticker", "f1", "f2", "f3", "target"])


def test_rolling_vs_expanding_window_starts() -> None:
    dates = pd.bdate_range("2018-01-02", "2024-12-31")
    exp_folds = build_walk_forward_folds(
        dates,
        train_years=4,
        step_months=6,
        val_days=20,
        purge_days=2,
        window_mode="expanding",
    )
    roll_folds = build_walk_forward_folds(
        dates,
        train_years=4,
        step_months=6,
        val_days=20,
        purge_days=2,
        window_mode="rolling",
    )
    assert len(exp_folds) >= 3
    assert len(roll_folds) == len(exp_folds)
    # Expanding keeps train_start fixed at dates[0]
    assert all(f.train_start == exp_folds[0].train_start for f in exp_folds)
    # Rolling advances train_start strictly forward after fold 0
    assert roll_folds[-1].train_start > roll_folds[0].train_start


def test_test_fold_collinearity_does_not_alter_prior_fold_predictions() -> None:
    panel = _make_wf_panel(n_days=350, n_tickers=6)
    dates = sorted(panel["date"].unique())
    # Make f2 independent in train/fold0, but identical to f1 in the last 30 days (fold 1+)
    p_shift = panel.copy()
    test_mask = p_shift["date"] >= dates[-30]
    p_shift.loc[test_mask, "f2"] = p_shift.loc[test_mask, "f1"]

    kwargs = dict(
        train_years=1,
        step_months=1,
        val_days=10,
        purge_days=2,
        seq_len=3,
        d_model=8,
        epochs=1,
        collinearity_threshold=0.85,
        random_state=7,
    )
    res_orig = run_walk_forward_transalpha(panel, ["f1", "f2", "f3"], **kwargs)
    res_shift = run_walk_forward_transalpha(p_shift, ["f1", "f2", "f3"], **kwargs)

    # Compare the OOS folds before dates[-30]
    early_orig = res_orig.loc[res_orig["date"] < dates[-30]].reset_index(drop=True)
    early_shift = res_shift.loc[res_shift["date"] < dates[-30]].reset_index(drop=True)
    assert not early_orig.empty
    pd.testing.assert_frame_equal(early_orig, early_shift)


def test_fold_cache_invalidates_when_params_or_features_change(tmp_path: Path) -> None:
    panel = _make_wf_panel(n_days=320, n_tickers=6)
    cache_dir = tmp_path / "wf_cache"
    res1 = run_walk_forward_transalpha(
        panel,
        ["f1", "f2"],
        train_years=1,
        step_months=6,
        val_days=10,
        purge_days=2,
        seq_len=3,
        d_model=8,
        epochs=2,
        random_state=7,
        fold_cache_dir=cache_dir,
    )
    # Re-run with different feature_cols or d_model on SAME cache_dir -> must NOT reuse stale cache!
    res2 = run_walk_forward_transalpha(
        panel,
        ["f1", "f3"],
        train_years=1,
        step_months=6,
        val_days=10,
        purge_days=2,
        seq_len=3,
        d_model=8,
        epochs=2,
        random_state=7,
        fold_cache_dir=cache_dir,
    )
    assert not np.allclose(
        res1["score"].to_numpy(), res2["score"].to_numpy(), atol=1e-6
    )


def test_boundary_delayed_label_purged_from_training() -> None:
    panel = _make_wf_panel(n_days=320, n_tickers=6)
    dates = sorted(panel["date"].unique())
    folds = build_walk_forward_folds(
        dates, train_years=1, step_months=6, val_days=10, purge_days=2
    )
    fold0 = folds[0]
    # Delay label_available_at on fold0.train_end past val_start and poison its target
    p_delay = panel.copy()
    p_delay["label_available_at"] = p_delay["date"]
    p_delay.loc[p_delay["date"] == fold0.train_end, "label_available_at"] = (
        fold0.val_start + pd.Timedelta(days=10)
    )
    p_delay.loc[p_delay["date"] == fold0.train_end, "target"] = 1e6

    p_clean = panel.loc[panel["date"] != fold0.train_end].copy()
    p_clean["label_available_at"] = p_clean["date"]

    kwargs = dict(
        train_years=1,
        step_months=6,
        val_days=10,
        purge_days=2,
        seq_len=3,
        d_model=8,
        epochs=2,
        random_state=7,
    )
    r_delay = run_walk_forward_transalpha(p_delay, ["f1", "f2"], **kwargs)
    r_clean = run_walk_forward_transalpha(p_clean, ["f1", "f2"], **kwargs)
    pd.testing.assert_frame_equal(r_delay, r_clean)
