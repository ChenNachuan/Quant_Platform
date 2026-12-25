"""U01 counterexamples & regression tests: empty events / empty compute results
must not silently delete existing factor history.
"""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from core.config import use_data_root
from factor_library.stock.orderflow_microstructure import (
    MICROSTRUCTURE_FACTOR_NAMES,
    MICROSTRUCTURE_FACTOR_VERSION,
    LobObiL1Mean,
)
from research.factor.storage import load_factor, save_factor_replace_range
from scripts.data_processing.build_orderflow_l2 import process_day
from scripts.factors.build_l2_microstructure_factors import (
    main as build_l2_main,
    process_single_day,
)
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


def _write_empty_parquet_preserving_schema(path: Path) -> None:
    schema = pq.read_schema(path)
    empty_table = pa.Table.from_pylist([], schema=schema)
    pq.write_table(empty_table, path)


def test_u01_empty_events_with_nonempty_trades_fails_fast_and_preserves_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Empty events + non-empty trades must fail fast and never delete 2025-01-02 history."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))

    with use_data_root(data_root):
        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-03", "--workers", "1"],
            monkeypatch,
        )
        ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
        _write_empty_parquet_preserving_schema(ev_02)

        with pytest.raises(ValueError, match="empty events"):
            _run_build_l2(
                [
                    "--start",
                    "2025-01-02",
                    "--end",
                    "2025-01-03",
                    "--resume",
                    "--workers",
                    "1",
                ],
                monkeypatch,
            )

        for name in MICROSTRUCTURE_FACTOR_NAMES:
            df = load_factor(
                name,
                version=MICROSTRUCTURE_FACTOR_VERSION,
                start="2025-01-01",
                end="2025-01-10",
                base_dir=data_root / "factors",
            )
            dates = set(pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d").unique())
            assert dates == {"2025-01-02", "2025-01-03"}, f"{name}: {dates}"


def test_u01_empty_events_and_empty_trades_preserves_existing_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Empty events + empty trades is an empty day and must not delete existing history."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))

    with use_data_root(data_root):
        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-03", "--workers", "1"],
            monkeypatch,
        )
        ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
        tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
        _write_empty_parquet_preserving_schema(ev_02)
        _write_empty_parquet_preserving_schema(tr_02)

        _run_build_l2(
            [
                "--start",
                "2025-01-02",
                "--end",
                "2025-01-03",
                "--resume",
                "--workers",
                "1",
            ],
            monkeypatch,
        )

        for name in MICROSTRUCTURE_FACTOR_NAMES:
            df = load_factor(
                name,
                version=MICROSTRUCTURE_FACTOR_VERSION,
                start="2025-01-01",
                end="2025-01-10",
                base_dir=data_root / "factors",
            )
            dates = set(pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d").unique())
            assert dates == {"2025-01-02", "2025-01-03"}, f"{name}: {dates}"
            meta = json.loads(
                (
                    data_root
                    / "factors"
                    / "daily"
                    / name
                    / f"v{MICROSTRUCTURE_FACTOR_VERSION}"
                    / "metadata.json"
                ).read_text(encoding="utf-8")
            )
            assert meta["row_count"] == len(df)


def test_u01_nonempty_events_producing_empty_result_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If non-empty events produce an empty result, process_single_day must fail fast."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2),))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"

    monkeypatch.setattr(
        "scripts.factors.build_l2_microstructure_factors._compute_events_rows",
        lambda *a, **kw: ([], 8),
    )
    with pytest.raises(ValueError, match="empty microstructure"):
        process_single_day(ev_02)


def test_u01_storage_replace_range_blocks_empty_data_from_deleting_history(
    tmp_path: Path,
) -> None:
    """Storage layer must refuse to delete existing history when given empty data."""
    factor = LobObiL1Mean()
    base_dir = tmp_path / "factors"
    df_init = pd.DataFrame(
        {
            "date": pd.to_datetime(["2025-01-02", "2025-01-03"]),
            "ticker": ["000001.SZ", "000001.SZ"],
            factor.name: [0.1, 0.2],
        }
    )
    save_factor_replace_range(factor, df_init, base_dir=base_dir)

    empty_df = df_init.iloc[0:0].copy()
    with pytest.raises(ValueError, match="empty"):
        save_factor_replace_range(
            factor,
            empty_df,
            base_dir=base_dir,
            dates=["2025-01-02"],
        )

    after = load_factor(
        factor.name,
        version=factor.version,
        start="2025-01-01",
        end="2025-01-10",
        base_dir=base_dir,
    )
    assert len(after) == 2
