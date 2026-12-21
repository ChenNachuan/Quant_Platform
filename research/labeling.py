"""Forward-return labeling and fitting-window target normalization."""

from __future__ import annotations

import numpy as np
import pandas as pd

_KEYS = ["date", "ticker"]


def forward_open_return(bars_daily: pd.DataFrame, *, horizon: int = 1) -> pd.Series:
    """Return the adjusted ``t+1 open -> t+1+horizon open`` return aligned to date ``t``.

    Sorting occurs on a private copy and results are restored to the caller's
    original index. Rows without both future opens are ``NaN`` rather than
    back-filled, preventing lookahead leakage at the tail of the sample.
    """
    if horizon < 1:
        raise ValueError("horizon must be at least 1")
    missing = [col for col in (*_KEYS, "open") if col not in bars_daily]
    if missing:
        raise ValueError(f"bars_daily is missing columns {missing}")
    work = bars_daily.copy()
    work["_order"] = np.arange(len(work))
    work["date"] = pd.to_datetime(work["date"])
    work = work.sort_values(["ticker", "date"], kind="mergesort")
    price = pd.to_numeric(work["open"], errors="coerce")
    if "adjfactor" in work:
        price = price * pd.to_numeric(work["adjfactor"], errors="coerce")
    grouped = price.groupby(work["ticker"], sort=False)
    entry = grouped.shift(-1)
    exit_ = grouped.shift(-(1 + horizon))
    result = (exit_ / entry - 1.0).where(entry.gt(0) & exit_.gt(0))
    work["_target"] = result
    ordered = work.sort_values("_order", kind="mergesort").set_index(bars_daily.index)
    return pd.Series(
        ordered["_target"].to_numpy(), index=bars_daily.index, name="target"
    )


def transform_target(
    frame: pd.DataFrame,
    target_col: str,
    boundary: str | pd.Timestamp,
    *,
    quantile: float = 0.025,
) -> pd.DataFrame:
    """Two-sided quantile winsorization + per-date z-score on fitting rows only."""
    if not 0.0 <= quantile < 0.5:
        raise ValueError("quantile must be in [0.0, 0.5)")
    if "date" not in frame or target_col not in frame:
        raise ValueError(f"frame must contain 'date' and {target_col!r}")
    out = frame.copy()
    out["date"] = pd.to_datetime(out["date"])
    bound_ts = pd.Timestamp(boundary)
    mask = out["date"] <= bound_ts
    if not mask.any():
        return out

    def _winsorize_and_zscore(series: pd.Series) -> pd.Series:
        vals = pd.to_numeric(series, errors="coerce").astype("float64")
        if vals.notna().sum() < 2:
            return vals.where(vals.isna(), 0.0)
        if quantile > 0.0:
            low = float(vals.quantile(quantile))
            high = float(vals.quantile(1.0 - quantile))
            clipped = vals.clip(low, high)
        else:
            clipped = vals
        mu, sigma = float(clipped.mean()), float(clipped.std())
        if not np.isfinite(sigma) or sigma <= 1e-12:
            return clipped.where(clipped.isna(), 0.0)
        return (clipped - mu) / sigma

    out.loc[mask, target_col] = (
        out.loc[mask]
        .groupby("date", sort=False)[target_col]
        .transform(_winsorize_and_zscore)
    )
    return out
