"""T02 counterexamples & regression tests: events and trades internal date
and exchange_trade_key validation.
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from core.config import use_data_root
from factor_library.stock.orderflow_microstructure import (
    MICROSTRUCTURE_FACTOR_VERSION,
)
from research.factor.storage import load_factor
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


def test_t02_wrong_trade_date_in_trades_fails_fast(tmp_path: Path) -> None:
    """2025-01-02 events paired with trades having trade_date=2025-01-03 must fail fast."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
    tr_03 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-03.parquet"

    # Overwrite 2025-01-02 trades with 2025-01-03 trades (trade_date=2025-01-03)
    df_03 = pd.read_parquet(tr_03)
    df_03["aggressor_side"] = 1
    df_03.to_parquet(tr_02, index=False)

    with pytest.raises(ValueError, match="trade_date"):
        process_single_day(ev_02)


def test_t02_mixed_trade_dates_in_trades_fails_fast(tmp_path: Path) -> None:
    """Mixed trade_date values inside a single-day trades file must fail fast."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
    tr_03 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-03.parquet"

    df_02 = pd.read_parquet(tr_02)
    df_03 = pd.read_parquet(tr_03)
    pd.concat([df_02, df_03], ignore_index=True).to_parquet(tr_02, index=False)

    with pytest.raises(ValueError, match="trade_date"):
        process_single_day(ev_02)


def test_t02_wrong_or_missing_date_in_events_fails_fast(tmp_path: Path) -> None:
    """Events with wrong trade_date or missing trade_date column must fail fast."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2),))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"

    df_ev = pd.read_parquet(ev_02)
    df_bad_date = df_ev.copy()
    df_bad_date["trade_date"] = date(2025, 1, 3)
    df_bad_date.to_parquet(ev_02, index=False)
    with pytest.raises(ValueError, match="trade_date"):
        process_single_day(ev_02)

    df_no_col = df_ev.drop(columns=["trade_date"])
    df_no_col.to_parquet(ev_02, index=False)
    with pytest.raises(ValueError, match="trade_date"):
        process_single_day(ev_02)


def test_t02_duplicate_exchange_trade_key_fails_fast(tmp_path: Path) -> None:
    """Duplicate exchange_trade_key within (trade_date, ticker) must fail fast."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2),))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"

    df_tr = pd.read_parquet(tr_02)
    dup = pd.concat([df_tr.iloc[[0]], df_tr.iloc[[0]]], ignore_index=True)
    dup.to_parquet(tr_02, index=False)

    with pytest.raises(ValueError, match="exchange_trade_key"):
        process_single_day(ev_02)


def test_t02_valid_empty_trades_table_succeeds(tmp_path: Path) -> None:
    """A valid 0-row trades table with proper schema must still succeed cleanly."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2),))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"

    df_tr = pd.read_parquet(tr_02).iloc[0:0]
    df_tr.to_parquet(tr_02, index=False)

    out = process_single_day(ev_02)
    assert len(out) == 1
    assert out["ticker"].iloc[0] == "000001.SZ"


def test_t02_validation_failure_does_not_corrupt_existing_factors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If a subsequent build fails validation, previously saved factors remain intact."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))
    with use_data_root(data_root):
        monkeypatch.setattr(
            sys,
            "argv",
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
        build_l2_main()
        before = load_factor(
            "l2_active_buy_ratio",
            version=MICROSTRUCTURE_FACTOR_VERSION,
            start="2025-01-01",
            end="2025-01-10",
            base_dir=data_root / "factors",
        )

        # Corrupt 2025-01-03 trades with 2025-01-02 trade_date
        tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
        tr_03 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-03.parquet"
        pd.read_parquet(tr_02).to_parquet(tr_03, index=False)

        monkeypatch.setattr(
            sys,
            "argv",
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
        with pytest.raises(ValueError, match="trade_date"):
            build_l2_main()

        after = load_factor(
            "l2_active_buy_ratio",
            version=MICROSTRUCTURE_FACTOR_VERSION,
            start="2025-01-01",
            end="2025-01-10",
            base_dir=data_root / "factors",
        )
        pd.testing.assert_frame_equal(before, after)
