"""X03 counterexamples: PIT date precision must be independent of column dtype."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from research.factor.pit import select_pit_vintage


def test_x03_ann_date_precision_identical_across_dtypes_and_parquet(
    tmp_path: Path,
) -> None:
    """Counterexample: str vs datetime64 vs date vs Parquet must return identical 0 rows at 09:30."""
    decision = "2025-03-20 09:30:00"
    df_str = pd.DataFrame(
        {
            "ticker": ["000001.SZ"],
            "report_period": ["2024-12-31"],
            "ann_date": ["2025-03-20"],
            "profit": [10.0],
        }
    )
    df_dt64 = df_str.copy()
    df_dt64["ann_date"] = pd.to_datetime(df_dt64["ann_date"])

    df_date = df_str.copy()
    df_date["ann_date"] = [date(2025, 3, 20)]

    pq_path = tmp_path / "disc.parquet"
    df_dt64.to_parquet(pq_path, index=False)
    df_pq = pd.read_parquet(pq_path)

    for label, frame in [
        ("str", df_str),
        ("datetime64", df_dt64),
        ("date", df_date),
        ("parquet", df_pq),
    ]:
        out = select_pit_vintage(frame, decision)
        assert out.empty, f"expected 0 rows for dtype={label}, got {len(out)}"


def test_x03_verified_midnight_timestamp_is_visible() -> None:
    """Explicit verified_available_at='2025-03-20 00:00:00' IS visible at 09:30."""
    df = pd.DataFrame(
        {
            "ticker": ["000001.SZ"],
            "report_period": ["2024-12-31"],
            "ann_date": [pd.Timestamp("2025-03-20")],
            "verified_available_at": ["2025-03-20 00:00:00"],
            "profit": [42.0],
        }
    )
    out = select_pit_vintage(df, "2025-03-20 09:30:00")
    assert len(out) == 1
    assert out["profit"].iloc[0] == pytest.approx(42.0)

    df_prec = pd.DataFrame(
        {
            "ticker": ["000001.SZ"],
            "report_period": ["2024-12-31"],
            "ann_date": [pd.Timestamp("2025-03-20 00:00:00")],
            "ann_precision": ["timestamp"],
            "profit": [42.0],
        }
    )
    out_prec = select_pit_vintage(df_prec, "2025-03-20 09:30:00")
    assert len(out_prec) == 1
    assert out_prec["profit"].iloc[0] == pytest.approx(42.0)
