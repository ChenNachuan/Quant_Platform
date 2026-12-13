"""Contracts for leakage-safe walk-forward utilities."""

from __future__ import annotations

import numpy as np
import pandas as pd

from research.ml import build_walk_forward_folds, compute_time_decay_weights


def test_walk_forward_has_two_trading_day_purge_gaps_and_no_overlap() -> None:
    dates = pd.date_range("2018-01-02", "2026-12-31", freq="B")
    folds = build_walk_forward_folds(dates, val_days=20, purge_days=2)
    positions = {date: index for index, date in enumerate(dates)}

    assert folds
    for fold in folds:
        assert positions[fold.val_start] - positions[fold.train_end] - 1 == 2
        assert positions[fold.test_start] - positions[fold.val_end] - 1 == 2
        assert fold.train_end < fold.val_start <= fold.val_end < fold.test_start
        assert fold.test_start <= fold.test_end
    for previous, current in zip(folds, folds[1:]):
        assert previous.test_end < current.test_start


def test_time_decay_weights_are_monotonic_and_mean_normalized() -> None:
    dates = pd.date_range("2024-01-02", periods=8, freq="B")

    weights = compute_time_decay_weights(dates, dates[-1], half_life=4)

    assert weights.dtype == np.float64
    assert np.isclose(weights.mean(), 1.0)
    assert np.all(np.diff(weights) > 0)
    assert weights[-1] > weights[0]
