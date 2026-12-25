"""Point-in-time (PIT) financial statement vintage selection and TTM helpers."""

from __future__ import annotations

from datetime import date
from typing import Iterable

import numpy as np
import pandas as pd

_UNIT_FACTORS: dict[str, float] = {
    "yuan": 1.0,
    "wan": 1e4,
    "yi": 1e8,
}


def _parse_fiscal_year_quarter(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    dt = pd.to_datetime(series)
    month = dt.dt.month
    quarter = ((month - 1) // 3) + 1
    return dt.dt.year.astype("int64"), quarter.astype("int64")


def convert_currency_unit(
    values: pd.Series,
    from_unit: str,
    to_unit: str = "yuan",
) -> pd.Series:
    """Convert monetary series across ``yuan``, ``wan``, and ``yi``."""
    if from_unit not in _UNIT_FACTORS or to_unit not in _UNIT_FACTORS:
        raise ValueError(
            f"Unsupported currency unit conversion: {from_unit!r} -> {to_unit!r}"
        )
    scale = _UNIT_FACTORS[from_unit] / _UNIT_FACTORS[to_unit]
    return pd.to_numeric(values, errors="coerce") * scale


_EOD_OFFSET = pd.Timedelta(hours=23, minutes=59, seconds=59, microseconds=999999)


def _parse_available_timestamp(
    val: object,
    *,
    precision: str | None = None,
) -> pd.Timestamp:
    """Parse timestamp with dtype-independent conservative EOD rule for date-only values."""
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return pd.NaT
    ts = pd.Timestamp(val)
    if pd.isna(ts):
        return pd.NaT
    if precision == "timestamp":
        return ts
    if precision == "date":
        return ts.normalize() + _EOD_OFFSET
    # Without explicit precision/verified_available_at, any 00:00:00.000000 value
    # is conservatively treated as end-of-day regardless of str/date/datetime64/Parquet dtype.
    if ts == ts.normalize():
        return ts.normalize() + _EOD_OFFSET
    return ts


def select_pit_vintage(
    disclosures: pd.DataFrame,
    decision_date: date | str,
    *,
    ticker_col: str = "ticker",
    period_col: str = "report_period",
    published_col: str = "ann_date",
    revision_col: str = "revision_seq",
    verified_col: str = "verified_available_at",
    precision_col: str = "ann_precision",
) -> pd.DataFrame:
    """Select latest whole-row disclosed version per ``(ticker, report_period)`` as of ``decision_date``."""
    required = {ticker_col, period_col, published_col}
    missing = sorted(required - set(disclosures.columns))
    if missing:
        raise ValueError(f"disclosures is missing required columns: {missing}")
    if disclosures.empty:
        return disclosures.copy()

    cutoff = _parse_available_timestamp(decision_date)
    work = disclosures.copy()
    has_verified = verified_col in work.columns
    has_precision = precision_col in work.columns

    pub_ts_list: list[pd.Timestamp] = []
    for row in work.to_dict("records"):
        v_raw = row.get(verified_col) if has_verified else None
        if (
            v_raw is not None
            and not (isinstance(v_raw, float) and np.isnan(v_raw))
            and not pd.isna(v_raw)
        ):
            pub_ts_list.append(_parse_available_timestamp(v_raw, precision="timestamp"))
        else:
            prec = (
                str(row.get(precision_col)).lower()
                if has_precision and pd.notna(row.get(precision_col))
                else None
            )
            pub_ts_list.append(
                _parse_available_timestamp(row[published_col], precision=prec)
            )
    work["_pub_ts"] = pd.Series(pub_ts_list, index=work.index)
    if work["_pub_ts"].isna().any():
        raise ValueError(f"disclosures contains invalid {published_col!r} timestamps")
    work = work.loc[work["_pub_ts"] <= cutoff].copy()
    if work.empty:
        return work.drop(columns=["_pub_ts"]).reset_index(drop=True)

    version_keys = [ticker_col, period_col, "_pub_ts"]
    if revision_col in work.columns:
        version_keys.append(revision_col)
    for _, grp in work.groupby(version_keys, sort=False):
        if len(grp) > 1:
            dedup = grp.drop(columns=["_pub_ts"]).drop_duplicates()
            if len(dedup) > 1:
                raise ValueError(
                    f"PIT disclosure version conflict for keys={version_keys}"
                )

    work = work.sort_values(version_keys, kind="mergesort")
    vintage = (
        work.drop_duplicates(subset=[ticker_col, period_col], keep="last")
        .sort_values([ticker_col, period_col], kind="mergesort")
        .drop(columns=["_pub_ts"])
        .reset_index(drop=True)
    )
    return vintage


def ytd_to_quarter(
    vintage: pd.DataFrame,
    value_cols: Iterable[str],
    *,
    reset_at_fiscal_year: bool = True,
    ticker_col: str = "ticker",
    period_col: str = "report_period",
) -> pd.DataFrame:
    """Convert cumulative YTD report values to single-quarter values per ticker."""
    cols = list(value_cols)
    work = vintage.copy()
    if work.empty:
        for c in cols:
            work[f"{c}_q"] = pd.Series(dtype="float64")
        work["quarter_status"] = pd.Series(dtype="object")
        return work

    fy, fq = _parse_fiscal_year_quarter(work[period_col])
    work["_fy"] = fy
    work["_fq"] = fq
    work = work.sort_values([ticker_col, "_fy", "_fq"], kind="mergesort").reset_index(
        drop=True
    )
    for c in cols:
        work[f"{c}_q"] = np.nan
    work["quarter_status"] = "ok"

    for _, grp in work.groupby(ticker_col, sort=False):
        idxs = grp.index.to_list()
        by_yq = {(int(work.at[i, "_fy"]), int(work.at[i, "_fq"])): i for i in idxs}
        for i in idxs:
            y = int(work.at[i, "_fy"])
            q = int(work.at[i, "_fq"])
            if q == 1 and reset_at_fiscal_year:
                for c in cols:
                    work.at[i, f"{c}_q"] = float(work.at[i, c])
                continue
            prev_key = (y, q - 1) if q > 1 else (y - 1, 4)
            prev_idx = by_yq.get(prev_key)
            if prev_idx is None:
                work.at[i, "quarter_status"] = "missing_prior_quarter"
                continue
            for c in cols:
                cur_val = pd.to_numeric(work.at[i, c], errors="coerce")
                prev_val = pd.to_numeric(work.at[prev_idx, c], errors="coerce")
                if pd.isna(cur_val) or pd.isna(prev_val):
                    work.at[i, "quarter_status"] = "missing_prior_value"
                else:
                    work.at[i, f"{c}_q"] = float(cur_val - prev_val)

    return work.drop(columns=["_fy", "_fq"])


def require_four_consecutive_quarters(
    quarterly: pd.DataFrame,
    value_cols: Iterable[str],
    *,
    ticker_col: str = "ticker",
    period_col: str = "report_period",
) -> pd.DataFrame:
    """Compute TTM only when 4 exact consecutive quarters are present and finite."""
    cols = list(value_cols)
    work = quarterly.copy()
    if work.empty:
        for c in cols:
            work[f"{c}_ttm"] = pd.Series(dtype="float64")
        work["ttm_status"] = pd.Series(dtype="object")
        return work

    fy, fq = _parse_fiscal_year_quarter(work[period_col])
    work["_fy"] = fy
    work["_fq"] = fq
    work = work.sort_values([ticker_col, "_fy", "_fq"], kind="mergesort").reset_index(
        drop=True
    )
    for c in cols:
        work[f"{c}_ttm"] = np.nan
    work["ttm_status"] = "ok"

    for _, grp in work.groupby(ticker_col, sort=False):
        idxs = grp.index.to_list()
        by_qidx = {int(work.at[i, "_fy"]) * 4 + int(work.at[i, "_fq"]): i for i in idxs}
        for i in idxs:
            q_end = int(work.at[i, "_fy"]) * 4 + int(work.at[i, "_fq"])
            needed = [by_qidx.get(q_end - k) for k in range(4)]
            if any(n is None for n in needed):
                work.at[i, "ttm_status"] = "missing_quarter"
                continue
            for c in cols:
                vals = [pd.to_numeric(work.at[n, c], errors="coerce") for n in needed]
                if any(pd.isna(v) or not np.isfinite(v) for v in vals):
                    work.at[i, "ttm_status"] = "missing_value"
                else:
                    work.at[i, f"{c}_ttm"] = float(sum(vals))

    return work.drop(columns=["_fy", "_fq"])
