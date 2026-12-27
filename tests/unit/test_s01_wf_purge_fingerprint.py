"""S01 counterexample tests: Walk-Forward input fingerprint covers purge-gap history & seq_len."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from research.ml.walk_forward import build_walk_forward_folds
from strategies.stock.transalpha.train import run_walk_forward_transalpha


def _make_panel(n_days: int = 320, n_tickers: int = 6, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2020-01-02", periods=n_days)
    rows = []
    for d in dates:
        for i in range(n_tickers):
            f1 = float(rng.normal())
            f2 = float(rng.normal())
            rows.append((d, f"{i + 1:06d}.SZ", f1, f2, 0.02 * f1 - 0.01 * f2))
    return pd.DataFrame(rows, columns=["date", "ticker", "f1", "f2", "target"])


def test_s01_purge_gap_feature_mutation_invalidates_wf_cache(tmp_path: Path) -> None:
    panel = _make_panel()
    folds = build_walk_forward_folds(
        panel["date"].unique(), train_years=1, step_months=6, val_days=10, purge_days=2
    )
    fold0 = folds[0]
    cache_dir = tmp_path / "wf_cache"
    kwargs = dict(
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
    res_orig = run_walk_forward_transalpha(panel, ["f1", "f2"], **kwargs)

    # Mutate ONLY the purge-gap historical features (val_end < date < test_start)
    mutated = panel.copy()
    purge_mask = (mutated["date"] > fold0.val_end) & (
        mutated["date"] < fold0.test_start
    )
    assert purge_mask.any()
    mutated.loc[purge_mask, "f1"] *= -50.0

    res_cached = run_walk_forward_transalpha(mutated, ["f1", "f2"], **kwargs)
    res_fresh = run_walk_forward_transalpha(
        mutated,
        ["f1", "f2"],
        **{k: v for k, v in kwargs.items() if k != "fold_cache_dir"},
    )
    # Must NOT reuse stale res_orig, and MUST match fresh uncached calculation!
    assert not np.allclose(
        res_orig["score"].to_numpy(), res_cached["score"].to_numpy(), atol=1e-6
    )
    pd.testing.assert_frame_equal(res_cached, res_fresh)


def test_s01_test_target_mutation_keeps_predictions_and_seq_len_invalidates(
    tmp_path: Path,
) -> None:
    panel = _make_panel()
    folds = build_walk_forward_folds(
        panel["date"].unique(), train_years=1, step_months=6, val_days=10, purge_days=2
    )
    fold0 = folds[0]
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
    res_base = run_walk_forward_transalpha(panel, ["f1", "f2"], **kwargs)

    # Identical input hits cache cleanly
    res_hit = run_walk_forward_transalpha(panel, ["f1", "f2"], **kwargs)
    pd.testing.assert_frame_equal(res_base, res_hit)

    # Mutating test-period target must NOT alter predictions
    p_targ = panel.copy()
    p_targ.loc[p_targ["date"] >= fold0.test_start, "target"] = 999.0
    res_targ = run_walk_forward_transalpha(p_targ, ["f1", "f2"], **kwargs)
    pd.testing.assert_frame_equal(res_base, res_targ)

    # Changing seq_len must invalidate cache
    res_seq5 = run_walk_forward_transalpha(
        panel, ["f1", "f2"], **{**kwargs, "seq_len": 5}
    )
    assert not np.allclose(
        res_base["score"].to_numpy(), res_seq5["score"].to_numpy(), atol=1e-6
    )
