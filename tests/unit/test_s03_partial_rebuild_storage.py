"""S03 counterexample tests: partial-range L2 factor rebuild must not clobber history."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from core.config import use_data_root
from factor_library.stock.orderflow_microstructure import MICROSTRUCTURE_FACTOR_NAMES
from scripts.data_processing.build_orderflow_l2 import process_day
from scripts.factors.build_l2_microstructure_factors import main as build_l2_main
from tests.unit.test_s02_orderflow_production import _write_raw_ticker_csvs


def _setup_two_year_l2(tmp_path: Path) -> Path:
    data_root = tmp_path / "quant_data"
    raw_root = tmp_path / "raw"
    for dt_val in (date(2024, 12, 31), date(2025, 1, 2), date(2025, 1, 3)):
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


def test_s03_partial_rebuild_preserves_same_year_and_cross_year_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_root = _setup_two_year_l2(tmp_path)

    # 1) Build full 2024-12-31 .. 2025-01-03
    monkeypatch.setattr(
        "sys.argv",
        [
            "build_l2_microstructure_factors.py",
            "--start",
            "2024-12-31",
            "--end",
            "2025-01-03",
            "--workers",
            "1",
        ],
    )
    with use_data_root(data_root):
        build_l2_main()

    for fname in MICROSTRUCTURE_FACTOR_NAMES:
        p2024 = data_root / "factors" / "daily" / fname / "v2.0" / "2024.parquet"
        p2025 = data_root / "factors" / "daily" / fname / "v2.0" / "2025.parquet"
        assert p2024.exists()
        assert len(pd.read_parquet(p2025)) == 2  # 2025-01-02 and 2025-01-03

    # 2) Partial rebuild ONLY 2025-01-02 -> 2025-01-03 and 2024.parquet MUST be preserved!
    monkeypatch.setattr(
        "sys.argv",
        [
            "build_l2_microstructure_factors.py",
            "--start",
            "2025-01-02",
            "--end",
            "2025-01-02",
            "--workers",
            "1",
            "--resume",
        ],
    )
    with use_data_root(data_root):
        build_l2_main()

    for fname in MICROSTRUCTURE_FACTOR_NAMES:
        p2024 = data_root / "factors" / "daily" / fname / "v2.0" / "2024.parquet"
        p2025 = data_root / "factors" / "daily" / fname / "v2.0" / "2025.parquet"
        assert p2024.exists(), f"2024 partition deleted for {fname}"
        df25 = pd.read_parquet(p2025)
        assert len(df25) == 2, f"2025-01-03 deleted for {fname}: got {len(df25)} rows"
        assert not df25.duplicated(["date", "ticker"]).any()
        assert (
            data_root / "factors" / "daily" / fname / "v2.0" / "metadata.json"
        ).exists()


def test_s03_missing_trades_in_partial_range_does_not_destroy_existing_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_root = _setup_two_year_l2(tmp_path)
    monkeypatch.setattr(
        "sys.argv",
        [
            "build_l2_microstructure_factors.py",
            "--start",
            "2025-01-02",
            "--end",
            "2025-01-03",
            "--workers",
            "1",
        ],
    )
    with use_data_root(data_root):
        build_l2_main()

    # Delete 2025-01-02 trades so rebuild of 2025-01-02 fails
    (data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet").unlink()
    monkeypatch.setattr(
        "sys.argv",
        [
            "build_l2_microstructure_factors.py",
            "--start",
            "2025-01-02",
            "--end",
            "2025-01-02",
            "--workers",
            "1",
        ],
    )
    with use_data_root(data_root), pytest.raises(FileNotFoundError):
        build_l2_main()

    # Existing 2025.parquet (both dates) must remain completely intact!
    p2025 = (
        data_root
        / "factors"
        / "daily"
        / "l2_active_buy_ratio"
        / "v2.0"
        / "2025.parquet"
    )
    assert len(pd.read_parquet(p2025)) == 2
