"""T01 counterexamples & regression tests: partial rebuilds must replace only
the exact set of successfully computed trading days, never wiping uncomputed
dates in ``[start, end]``.
"""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from core.config import use_data_root
from factor_library.stock.orderflow_microstructure import (
    MICROSTRUCTURE_FACTOR_NAMES,
    MICROSTRUCTURE_FACTOR_VERSION,
)
from research.factor.storage import load_factor
from scripts.data_processing.build_orderflow_l2 import process_day
from scripts.factors.build_l2_microstructure_factors import main as build_l2_main
from tests.unit.test_s02_orderflow_production import _write_raw_ticker_csvs


def _setup_days(tmp_path: Path, dates: tuple[date, ...]) -> Path:
    data_root = tmp_path / "quant_data"
    raw_root = tmp_path / "raw"
    for dt_val in dates:
        day_dir = tmp_path / f"extracted_{dt_val:%Y%m%d}"
        _write_raw_ticker_csvs(day_dir, "000001.SZ")
        process_day(
            dt_val,
            tickers=["000001.SZ"],
            raw_root=raw_root,
            data_root=data_root,
            output_root=None,
            extracted_dir=day_dir,
            overwrite=True,
        )
    return data_root


def _run_build_l2(argv: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["build_l2_microstructure_factors.py", *argv])
    build_l2_main()


def _assert_metadata_matches_disk(data_root: Path, expected_dates: set[str]) -> None:
    for name in MICROSTRUCTURE_FACTOR_NAMES:
        df = load_factor(
            name,
            version=MICROSTRUCTURE_FACTOR_VERSION,
            start="2024-01-01",
            end="2026-12-31",
            base_dir=data_root / "factors",
        )
        actual_dates = set(pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d").unique())
        assert actual_dates == expected_dates, f"{name}: got {actual_dates}"
        meta_path = (
            data_root
            / "factors"
            / "daily"
            / name
            / f"v{MICROSTRUCTURE_FACTOR_VERSION}"
            / "metadata.json"
        )
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        assert meta["row_count"] == len(df)
        assert meta["date_range"][0] == min(expected_dates)
        assert meta["date_range"][1] == max(expected_dates)


def test_t01_limit_1_with_resume_preserves_other_dates_in_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Running --limit 1 --resume over a 2-day range must keep day 2 for all 16 factors."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))

    with use_data_root(data_root):
        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-03", "--workers", "1"],
            monkeypatch,
        )
        _assert_metadata_matches_disk(data_root, {"2025-01-02", "2025-01-03"})

        _run_build_l2(
            [
                "--start",
                "2025-01-02",
                "--end",
                "2025-01-03",
                "--limit",
                "1",
                "--resume",
                "--workers",
                "1",
            ],
            monkeypatch,
        )
        _assert_metadata_matches_disk(data_root, {"2025-01-02", "2025-01-03"})


def test_t01_missing_input_date_in_range_preserves_existing_factor_date(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deleting 2025-01-02 events and rebuilding the 2-day range must keep old 2025-01-02 factors."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))

    with use_data_root(data_root):
        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-03", "--workers", "1"],
            monkeypatch,
        )
        ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
        ev_02.unlink()

        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-03", "--workers", "1"],
            monkeypatch,
        )
        _assert_metadata_matches_disk(data_root, {"2025-01-02", "2025-01-03"})


def test_t01_non_contiguous_dates_and_full_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Non-contiguous partial rebuild keeps intermediate dates; --full-overwrite replaces all."""
    data_root = _setup_days(
        tmp_path, (date(2025, 1, 2), date(2025, 1, 3), date(2025, 1, 6))
    )

    with use_data_root(data_root):
        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-06", "--workers", "1"],
            monkeypatch,
        )
        ev_03 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-03.parquet"
        ev_03.unlink()

        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-06", "--workers", "1"],
            monkeypatch,
        )
        _assert_metadata_matches_disk(
            data_root, {"2025-01-02", "2025-01-03", "2025-01-06"}
        )

        _run_build_l2(
            [
                "--start",
                "2025-01-02",
                "--end",
                "2025-01-06",
                "--full-overwrite",
                "--workers",
                "1",
            ],
            monkeypatch,
        )
        _assert_metadata_matches_disk(data_root, {"2025-01-02", "2025-01-06"})
