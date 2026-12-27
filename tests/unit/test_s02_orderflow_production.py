"""S02 integration counterexample: production build_orderflow_l2 -> build_l2_microstructure_factors."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from core.config import use_data_root
from scripts.data_processing.build_orderflow_l2 import process_day
from scripts.factors.build_l2_microstructure_factors import main as build_l2_main


def _write_raw_ticker_csvs(
    day_dir: Path, ticker: str, *, include_trades: bool = True
) -> None:
    tdir = day_dir / ticker
    tdir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "时间": ["93001000", "93002000", "93005000", "93006000"],
            "交易所委托号": ["101", "102", "103", "104"],
            "委托价格": ["100000", "100100", "100000", "100100"],
            "委托数量": ["500", "500", "400", "400"],
            "委托代码": ["B", "S", "B", "S"],
            "委托类型": ["2", "2", "2", "2"],
        }
    ).to_csv(tdir / "逐笔委托.csv", index=False, encoding="gb18030")

    if include_trades:
        pd.DataFrame(
            {
                "时间": ["93003000", "93007000"],
                "成交编号": ["1001", "1002"],
                "成交代码": ["0", "0"],
                "成交价格": ["100100", "100000"],
                "成交数量": ["200", "150"],
                "叫买序号": ["101", "103"],
                "叫卖序号": ["102", "104"],
            }
        ).to_csv(tdir / "逐笔成交.csv", index=False, encoding="gb18030")

    pd.DataFrame(
        {
            "时间": ["93003000", "93009000"],
            "成交价": ["100100", "100000"],
            "买一价": ["100000", "100000"],
            "买一量": ["300", "400"],
            "卖一价": ["100100", "100100"],
            "卖一量": ["300", "250"],
        }
    ).to_csv(tdir / "行情.csv", index=False, encoding="gb18030")


def test_s02_end_to_end_raw_csv_to_v2_microstructure_factors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """From raw CSVs -> build_orderflow_l2.process_day -> build_l2_microstructure_factors -> v2 factors."""
    data_root = tmp_path / "quant_data"
    raw_root = tmp_path / "raw"
    day_dir = tmp_path / "extracted_20250102"
    _write_raw_ticker_csvs(day_dir, "000001.SZ")
    _write_raw_ticker_csvs(day_dir, "000002.SZ")

    # 1) Production L2 cleaner entrypoint must produce events, trades, and snapshots
    process_day(
        date(2025, 1, 2),
        tickers=["000001.SZ", "000002.SZ"],
        raw_root=raw_root,
        data_root=data_root,
        output_root=None,
        extracted_dir=day_dir,
        overwrite=True,
    )
    ev_path = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_path = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
    sn_path = (
        data_root / "asset" / "cn_stock_orderflow_snapshots" / "2025-01-02.parquet"
    )
    assert ev_path.exists()
    assert tr_path.exists()
    assert sn_path.exists()
    assert pq.ParquetFile(tr_path).num_row_groups == 2

    # 2) Directly run v2 microstructure factor builder without any manual trades creation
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
    with use_data_root(data_root):
        build_l2_main()

    v2_path = (
        data_root
        / "factors"
        / "daily"
        / "l2_active_buy_ratio"
        / "v2.0"
        / "2025.parquet"
    )
    assert v2_path.exists()
    out_df = pd.read_parquet(v2_path)
    assert sorted(out_df["ticker"].tolist()) == ["000001.SZ", "000002.SZ"]


def test_s02_resume_backfills_missing_trades_when_events_exist(tmp_path: Path) -> None:
    """Dates with existing events/snapshots but missing trades must NOT be skipped on resume."""
    data_root = tmp_path / "quant_data"
    raw_root = tmp_path / "raw"
    day_dir = tmp_path / "extracted_20250102"
    _write_raw_ticker_csvs(day_dir, "000001.SZ")

    # Simulate legacy run where events & snapshots exist but trades is missing
    process_day(
        date(2025, 1, 2),
        tickers=["000001.SZ"],
        raw_root=raw_root,
        data_root=data_root,
        output_root=None,
        extracted_dir=day_dir,
        overwrite=True,
    )
    tr_path = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
    if tr_path.exists():
        tr_path.unlink()

    # Re-run with overwrite=False (resume): must backfill missing trades!
    process_day(
        date(2025, 1, 2),
        tickers=["000001.SZ"],
        raw_root=raw_root,
        data_root=data_root,
        output_root=None,
        extracted_dir=day_dir,
        overwrite=False,
    )
    assert tr_path.exists()
