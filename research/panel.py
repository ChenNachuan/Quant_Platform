"""Cross-sectional modeling frame assembly: universe filter + preprocessing + labeling."""

from __future__ import annotations

from typing import Iterable

import pandas as pd

from factor_library.universe import UniverseConfig, UniverseFilter
from research.labeling import build_forward_open_labels
from research.post_processor import PostProcessor, neutralize

_KEYS = ["date", "ticker"]


def preprocess_cross_sectional_features(
    features: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    bars_daily: pd.DataFrame | None = None,
    entity_info: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Apply the stock universe and per-date clean -> fill -> z-score pipeline.

    Neutralisation is applied only when ``industry`` and ``ln_market_cap``
    are present; ``is_st`` is honoured as a row-level exclusion when supplied.
    """
    cols = list(feature_cols)
    missing = [col for col in (*_KEYS, *cols) if col not in features]
    if missing:
        raise ValueError(f"features is missing columns {missing}")
    out = features.copy()
    out["date"] = pd.to_datetime(out["date"])
    if "is_st" in out:
        out = out.loc[~out["is_st"].fillna(False).astype(bool)].copy()
    if bars_daily is not None and not bars_daily.empty:
        bars = bars_daily.copy().rename(
            columns={"date": "timestamp", "ticker": "entity_id"}
        )
        if {"timestamp", "entity_id"}.issubset(bars):
            mask = UniverseFilter(UniverseConfig()).filter(bars, entity_info)
            allowed = mask.stack().rename("_allowed").reset_index()
            allowed.columns = ["date", "ticker", "_allowed"]
            allowed["date"] = pd.to_datetime(allowed["date"])
            out = out.merge(allowed, on=_KEYS, how="left")
            out = out.loc[out["_allowed"].fillna(False)].drop(columns="_allowed")

    if len(out) > 50_000:
        import polars as pl

        pl_df = pl.from_pandas(out)
        for col in cols:
            pl_df = pl_df.with_columns(pl.col(col).cast(pl.Float64))
        pl_df = pl_df.with_columns(
            [pl.col(col).median().over("date").alias(f"__med_{col}") for col in cols]
        )
        pl_df = pl_df.with_columns(
            [
                (pl.col(col) - pl.col(f"__med_{col}"))
                .abs()
                .median()
                .over("date")
                .alias(f"__mad_{col}")
                for col in cols
            ]
        )
        pl_df = pl_df.with_columns(
            [
                pl.when(pl.col(f"__mad_{col}") > 0)
                .then(
                    pl.col(col).clip(
                        pl.col(f"__med_{col}") - 3.0 * 1.4826 * pl.col(f"__mad_{col}"),
                        pl.col(f"__med_{col}") + 3.0 * 1.4826 * pl.col(f"__mad_{col}"),
                    )
                )
                .otherwise(pl.col(col))
                .alias(col)
                for col in cols
            ]
        ).drop([f"__med_{col}" for col in cols] + [f"__mad_{col}" for col in cols])
        pl_df = pl_df.with_columns(
            [
                pl.col(col).fill_null(pl.col(col).median().over("date")).alias(col)
                for col in cols
            ]
        )
        pl_df = pl_df.with_columns(
            [
                pl.when(pl.col(col).std().over("date") > 1e-12)
                .then(
                    (pl.col(col) - pl.col(col).mean().over("date"))
                    / pl.col(col).std().over("date")
                )
                .otherwise(0.0)
                .alias(col)
                for col in cols
            ]
        )
        out = pl_df.to_pandas()
        if {"industry", "ln_market_cap"}.issubset(out.columns):
            for col in cols:
                out = neutralize(out, col, size_col="ln_market_cap")
    else:
        processor = PostProcessor()
        for col in cols:
            out[col] = pd.to_numeric(out[col], errors="coerce")
            out = processor.transform(out, col)
            if {"industry", "ln_market_cap"}.issubset(out.columns):
                out = neutralize(out, col, size_col="ln_market_cap")
    return out.sort_values(_KEYS, kind="mergesort").reset_index(drop=True)


def build_modeling_frame(
    features: pd.DataFrame,
    feature_cols: Iterable[str],
    bars_daily: pd.DataFrame,
    *,
    entity_info: pd.DataFrame | None = None,
    horizon: int = 1,
    target_col: str = "target",
) -> pd.DataFrame:
    """Assemble a clean, universe-filtered, labeled cross-sectional modeling frame."""
    cols = list(feature_cols)
    bars = bars_daily.copy()
    bars["date"] = pd.to_datetime(bars["date"])
    labels = build_forward_open_labels(bars, horizon=horizon)[
        [
            *_KEYS,
            "decision_time",
            "entry_time",
            "label_end_time",
            "label_available_at",
            "label_status",
            "target",
        ]
    ].rename(columns={"target": target_col})

    frame = features.copy()
    frame["date"] = pd.to_datetime(frame["date"])
    if target_col not in frame.columns:
        frame = frame.merge(labels, on=_KEYS, how="left")
    return preprocess_cross_sectional_features(
        frame, cols, bars_daily=bars, entity_info=entity_info
    )
