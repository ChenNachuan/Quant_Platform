"""Unit tests for research.labeling and research.panel."""

from __future__ import annotations

import pandas as pd
import pytest

from research.labeling import forward_open_return, transform_target
from research.panel import build_modeling_frame


def test_forward_open_return_multi_horizon_and_no_lookahead() -> None:
    bars = pd.DataFrame(
        {
            "date": pd.date_range("2024-01-02", periods=5, freq="B"),
            "ticker": ["000001.SZ"] * 5,
            "open": [10.0, 11.0, 12.0, 13.2, 14.0],
            "adjfactor": [1.0, 1.0, 1.0, 1.0, 1.0],
        }
    )
    h1 = forward_open_return(bars, horizon=1)
    h2 = forward_open_return(bars, horizon=2)
    assert h1.iloc[0] == pytest.approx(12.0 / 11.0 - 1.0)
    assert h2.iloc[0] == pytest.approx(13.2 / 11.0 - 1.0)
    assert pd.isna(h2.iloc[-1]) and pd.isna(h2.iloc[-2]) and pd.isna(h2.iloc[-3])


def test_transform_target_only_normalizes_fitting_window() -> None:
    dates = pd.date_range("2024-01-02", periods=4, freq="B")
    rows = [(d, f"{t:06d}.SZ", float(t + 1)) for d in dates for t in range(10)]
    frame = pd.DataFrame(rows, columns=["date", "ticker", "target"])
    out = transform_target(frame, "target", boundary=dates[1])
    fit_rows = out.loc[out["date"] <= dates[1], "target"]
    oos_rows = out.loc[out["date"] > dates[1], "target"]
    assert abs(float(fit_rows.mean())) < 1e-12
    assert float(oos_rows.max()) == pytest.approx(10.0)


def test_build_modeling_frame_filters_st_and_standardizes() -> None:
    dates = pd.date_range("2024-01-02", periods=5, freq="B")
    rows = []
    for d in dates:
        for t in range(6):
            rows.append((d, f"{t:06d}.SZ", 10.0 + t, 1000.0, float(t * 2), t == 0))
    df = pd.DataFrame(rows, columns=["date", "ticker", "open", "volume", "f1", "is_st"])
    out = build_modeling_frame(
        df[["date", "ticker", "f1", "is_st"]],
        ["f1"],
        df[["date", "ticker", "open", "volume"]],
    )
    assert "000000.SZ" not in set(out["ticker"])
    assert "target" in out.columns
    per_day_mean = out.groupby("date")["f1"].mean().abs().max()
    assert per_day_mean < 1e-12
