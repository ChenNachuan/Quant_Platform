"""Leakage-safe walk-forward splits and recency weights for ML experiments."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np
import pandas as pd

__all__ = [
    "WalkForwardFold",
    "build_walk_forward_folds",
    "compute_time_decay_weights",
]


@dataclass(frozen=True)
class WalkForwardFold:
    """One expanding-window training, validation, and out-of-sample test split."""

    fold_id: int
    train_start: pd.Timestamp
    train_end: pd.Timestamp
    val_start: pd.Timestamp
    val_end: pd.Timestamp
    test_start: pd.Timestamp
    test_end: pd.Timestamp


def _sorted_unique_dates(dates: Sequence[pd.Timestamp | str]) -> pd.DatetimeIndex:
    """Parse a date sequence into its strictly increasing unique trading dates."""
    if len(dates) == 0:
        return pd.DatetimeIndex([])
    parsed = pd.DatetimeIndex(pd.to_datetime(list(dates), errors="raise"))
    if parsed.isna().any():
        raise ValueError("dates contains invalid timestamps")
    return pd.DatetimeIndex(parsed.unique()).sort_values()


def build_walk_forward_folds(
    dates: Sequence[pd.Timestamp | str],
    *,
    train_years: int = 4,
    step_months: int = 6,
    val_days: int = 60,
    purge_days: int = 2,
) -> list[WalkForwardFold]:
    """Build expanding training folds with validation/test leakage purge gaps.

    Boundaries are always selected from sorted unique *trading* dates.  Training
    starts at the first available date and expands each fold.  The two gaps are
    counted in trading dates: exactly ``purge_days`` observations separate
    train/validation and validation/test, respectively.
    """
    if train_years <= 0:
        raise ValueError("train_years must be positive")
    if step_months <= 0:
        raise ValueError("step_months must be positive")
    if val_days <= 0:
        raise ValueError("val_days must be positive")
    if purge_days < 0:
        raise ValueError("purge_days must be non-negative")

    trading_dates = _sorted_unique_dates(dates)
    if trading_dates.empty:
        return []

    first_test_date = trading_dates[0] + pd.DateOffset(years=train_years)
    test_start_index = int(trading_dates.searchsorted(first_test_date, side="left"))
    folds: list[WalkForwardFold] = []
    fold_id = 0

    while test_start_index < len(trading_dates):
        test_start = trading_dates[test_start_index]
        test_boundary = test_start + pd.DateOffset(months=step_months)
        test_end_index = int(trading_dates.searchsorted(test_boundary, side="left")) - 1
        if test_end_index < test_start_index:
            # A date is itself a trading day, but keep this defensive guard for
            # unusual timestamp inputs with mixed intraday precisions.
            test_end_index = test_start_index

        val_end_index = test_start_index - purge_days - 1
        val_start_index = val_end_index - val_days + 1
        train_end_index = val_start_index - purge_days - 1
        if train_end_index >= 0:
            folds.append(
                WalkForwardFold(
                    fold_id=fold_id,
                    train_start=trading_dates[0],
                    train_end=trading_dates[train_end_index],
                    val_start=trading_dates[val_start_index],
                    val_end=trading_dates[val_end_index],
                    test_start=test_start,
                    test_end=trading_dates[test_end_index],
                )
            )
            fold_id += 1

        next_test_date = test_start + pd.DateOffset(months=step_months)
        next_test_index = int(trading_dates.searchsorted(next_test_date, side="left"))
        if next_test_index <= test_start_index:
            raise RuntimeError("walk-forward test window did not advance")
        test_start_index = next_test_index

    return folds


def compute_time_decay_weights(
    dates: Sequence[pd.Timestamp | str],
    ref_date: pd.Timestamp | str,
    half_life: int = 252,
) -> np.ndarray:
    """Return mean-one exponential recency weights for sorted unique dates.

    Age is measured in trading-date index positions, not calendar days, so a
    long holiday does not make a sample artificially old.  Dates after the
    reference date receive age zero (rather than a weight above one), which
    makes the helper safe for a reference timestamp between trading sessions.
    """
    if half_life <= 0:
        raise ValueError("half_life must be positive")
    trading_dates = _sorted_unique_dates(dates)
    if trading_dates.empty:
        return np.array([], dtype=np.float64)
    reference = pd.Timestamp(ref_date)
    if pd.isna(reference):
        raise ValueError("ref_date must be a valid timestamp")
    reference_index = int(trading_dates.searchsorted(reference, side="right"))
    ages = np.maximum(reference_index - np.arange(len(trading_dates)), 0)
    weights = np.exp(-np.log(2.0) * ages / half_life).astype(np.float64)
    return weights / weights.mean(dtype=np.float64)
