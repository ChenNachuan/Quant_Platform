"""Forward-return labeling and fitting-window target normalization."""

from __future__ import annotations

from typing import Sequence

import numpy as np
import pandas as pd

_KEYS = ["date", "ticker"]


def build_forward_open_labels(
    bars_daily: pd.DataFrame,
    *,
    horizon: int = 1,
    calendar: Sequence[str | pd.Timestamp] | pd.DatetimeIndex | None = None,
) -> pd.DataFrame:
    """Build calendar-aligned ``t+1 open -> t+1+horizon open`` labels with availability metadata.

    Never shifts per-ticker rows across missing trading days: ``entry_time`` and
    ``label_end_time`` are resolved strictly against the unified trading calendar
    and exact-joined on ``(ticker, date)``.
    """
    if horizon < 1:
        raise ValueError("horizon must be at least 1")
    missing = [col for col in (*_KEYS, "open") if col not in bars_daily]
    if missing:
        raise ValueError(f"bars_daily is missing columns {missing}")

    if bars_daily.empty:
        return pd.DataFrame(
            columns=[
                "date",
                "ticker",
                "decision_time",
                "entry_time",
                "label_end_time",
                "label_available_at",
                "label_status",
                "target",
            ],
            index=bars_daily.index,
        )

    work = bars_daily.copy()
    work["date"] = pd.to_datetime(work["date"])

    if calendar is None:
        cal_dates = pd.DatetimeIndex(sorted(work["date"].dropna().unique()))
    else:
        cal_dates = pd.DatetimeIndex(sorted(pd.to_datetime(list(calendar)).unique()))

    pos_map = pd.Series(np.arange(len(cal_dates), dtype="int64"), index=cal_dates)
    dec_pos = work["date"].map(pos_map)

    entry_time = pd.Series(pd.NaT, index=work.index, dtype="datetime64[ns]")
    exit_time = pd.Series(pd.NaT, index=work.index, dtype="datetime64[ns]")
    valid_dec = dec_pos.notna()
    if valid_dec.any():
        pos_arr = dec_pos.loc[valid_dec].to_numpy(dtype="int64")
        e_pos = pos_arr + 1
        x_pos = pos_arr + 1 + horizon
        in_e = e_pos < len(cal_dates)
        in_x = x_pos < len(cal_dates)
        e_vals = np.full(len(pos_arr), np.datetime64("NaT"), dtype="datetime64[ns]")
        x_vals = np.full(len(pos_arr), np.datetime64("NaT"), dtype="datetime64[ns]")
        e_vals[in_e] = cal_dates.to_numpy()[e_pos[in_e]]
        x_vals[in_x] = cal_dates.to_numpy()[x_pos[in_x]]
        entry_time.loc[valid_dec] = e_vals
        exit_time.loc[valid_dec] = x_vals

    # Prepare exact-date bar lookup keyed by (ticker, date)
    bar_lookup = pd.DataFrame(
        {
            "ticker": work["ticker"],
            "date": work["date"],
            "_open": pd.to_numeric(work["open"], errors="coerce"),
            "_adj": (
                pd.to_numeric(work["adjfactor"], errors="coerce")
                if "adjfactor" in work
                else pd.Series(1.0, index=work.index, dtype="float64")
            ),
            "_susp": (
                work["is_suspended"].fillna(False).astype(bool)
                if "is_suspended" in work
                else pd.Series(False, index=work.index, dtype=bool)
            ),
            "_delisted": (
                work["is_delisted"].fillna(False).astype(bool)
                if "is_delisted" in work
                else pd.Series(False, index=work.index, dtype=bool)
            ),
            "_known": (
                pd.to_datetime(work["known_at"]) if "known_at" in work else work["date"]
            ),
        }
    ).drop_duplicates(subset=["ticker", "date"], keep="last")

    query_e = pd.DataFrame(
        {"_row_idx": work.index, "ticker": work["ticker"], "date": entry_time}
    )
    m_e = (
        query_e.merge(bar_lookup, on=["ticker", "date"], how="left")
        .set_index("_row_idx")
        .reindex(work.index)
    )

    query_x = pd.DataFrame(
        {"_row_idx": work.index, "ticker": work["ticker"], "date": exit_time}
    )
    m_x = (
        query_x.merge(bar_lookup, on=["ticker", "date"], how="left")
        .set_index("_row_idx")
        .reindex(work.index)
    )

    e_price = m_e["_open"] * m_e["_adj"]
    x_price = m_x["_open"] * m_x["_adj"]

    status = pd.Series("ok", index=work.index, dtype="object")
    tail_mask = entry_time.isna() | exit_time.isna()
    status = status.where(~tail_mask, "tail_beyond_calendar")

    no_tail = ~tail_mask
    miss_e = no_tail & m_e["_open"].isna() & m_e["_susp"].isna()
    miss_x = no_tail & ~miss_e & m_x["_open"].isna() & m_x["_susp"].isna()
    status = status.where(~miss_e, "missing_entry_bar")
    status = status.where(~miss_x, "missing_exit_bar")

    delist_e = no_tail & (m_e["_delisted"].eq(True) | m_x["_delisted"].eq(True))
    status = status.where(~delist_e, "delisted")

    susp_e = (status == "ok") & m_e["_susp"].eq(True)
    susp_x = (status == "ok") & ~susp_e & m_x["_susp"].eq(True)
    status = status.where(~susp_e, "suspended_entry")
    status = status.where(~susp_x, "suspended_exit")

    inv_e = (status == "ok") & (~np.isfinite(e_price) | (e_price <= 0))
    inv_x = (status == "ok") & ~inv_e & (~np.isfinite(x_price) | (x_price <= 0))
    status = status.where(~inv_e, "invalid_entry_price")
    status = status.where(~inv_x, "invalid_exit_price")

    ok_mask = status == "ok"
    target = pd.Series(np.nan, index=work.index, dtype="float64")
    target.loc[ok_mask] = (x_price.loc[ok_mask] / e_price.loc[ok_mask]) - 1.0

    avail = pd.Series(pd.NaT, index=work.index, dtype="datetime64[ns]")
    if ok_mask.any():
        avail.loc[ok_mask] = np.maximum(
            m_e.loc[ok_mask, "_known"].to_numpy(),
            m_x.loc[ok_mask, "_known"].to_numpy(),
        )

    return pd.DataFrame(
        {
            "date": work["date"],
            "ticker": work["ticker"],
            "decision_time": work["date"],
            "entry_time": entry_time,
            "label_end_time": exit_time,
            "label_available_at": avail,
            "label_status": status,
            "target": target,
        },
        index=bars_daily.index,
    )


def forward_open_return(
    bars_daily: pd.DataFrame,
    *,
    horizon: int = 1,
    calendar: Sequence[str | pd.Timestamp] | pd.DatetimeIndex | None = None,
) -> pd.Series:
    """Return the calendar-aligned adjusted ``t+1 open -> t+1+horizon open`` return."""
    labels = build_forward_open_labels(bars_daily, horizon=horizon, calendar=calendar)
    return pd.Series(labels["target"].to_numpy(), index=bars_daily.index, name="target")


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
