"""Unit tests for L2 batch archive discovery and external SSD storage support."""

from __future__ import annotations

import importlib.util
from datetime import date
from pathlib import Path


_SCRIPT = (
    Path(__file__).resolve().parents[2]
    / "scripts/data_processing/build_orderflow_l2.py"
)
_SPEC = importlib.util.spec_from_file_location("build_orderflow_l2", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
build_orderflow_l2 = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(build_orderflow_l2)


def test_discover_archive_dates_supports_all_documented_layouts(tmp_path: Path) -> None:
    raw_root = tmp_path / "raw"
    for archive in (
        raw_root / "2025/202501/20250102.7z",
        raw_root / "202502/20250203.7z",
        raw_root / "20250304.7z",
    ):
        archive.parent.mkdir(parents=True, exist_ok=True)
        archive.touch()
    (raw_root / "misc/20250405.7z").parent.mkdir(parents=True, exist_ok=True)
    (raw_root / "misc/20250405.7z").touch()
    (raw_root / "2025/202501/not-a-day.7z").touch()

    assert build_orderflow_l2.discover_archive_dates(raw_root, 2025) == [
        date(2025, 1, 2),
        date(2025, 2, 3),
        date(2025, 3, 4),
    ]


def test_discover_archive_tickers_filters_to_valid_stock_and_etf(
    tmp_path: Path,
) -> None:
    for name in (
        "000001.SZ",
        "600000.SH",
        "159915.SZ",
        "510300.SH",
        "000001.OF",
        "bad",
    ):
        (tmp_path / name).mkdir()
    (tmp_path / "README.txt").write_text("not a directory")

    assert build_orderflow_l2.discover_archive_tickers(tmp_path) == [
        "000001.SZ",
        "159915.SZ",
        "510300.SH",
        "600000.SH",
    ]


def test_link_output_root_migrates_parquet_and_replaces_asset_directories(
    tmp_path: Path,
) -> None:
    data_root = tmp_path / "quant_data"
    output_root = tmp_path / "ssd"
    stock_events = data_root / "asset/cn_stock_orderflow_events"
    stock_events.mkdir(parents=True)
    legacy_file = stock_events / "2025-01-02.parquet"
    legacy_file.write_bytes(b"legacy parquet")

    build_orderflow_l2.link_output_root_to_asset(data_root, output_root)

    migrated = output_root / "cn_stock_orderflow_events/2025-01-02.parquet"
    assert migrated.read_bytes() == b"legacy parquet"
    for table in build_orderflow_l2._ORDERFLOW_TABLES:
        asset_dir = data_root / "asset" / table
        assert asset_dir.is_symlink()
        assert asset_dir.resolve() == (output_root / table).resolve()
