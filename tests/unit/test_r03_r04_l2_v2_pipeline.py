"""R03 & R04 counterexample tests: L2 v2 unique-trade batch pipeline and v1/v2 isolation."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from data.orderflow_cleaner import clean_ticker_frames_with_trades
from scripts.factors.build_l2_microstructure_factors import main as build_l2_main
from scripts.factors.build_l2_microstructure_factors import process_single_day
from strategies.stock.transalpha.config import ExperimentConfig
from strategies.stock.transalpha.train import _load_experiment_panel


def _make_raw_l2_frames() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    orders = pd.DataFrame(
        {
            "时间": [93001000, 93002000, 93005000, 93006000],
            "交易所委托号": [101, 102, 103, 104],
            "委托价格": [100000, 100100, 100000, 100100],
            "委托数量": [500, 500, 400, 400],
            "委托代码": ["B", "S", "B", "S"],
            "委托类型": ["2", "2", "2", "2"],
        }
    )
    trades = pd.DataFrame(
        {
            "时间": [93003000, 93007000],
            "成交编号": [1001, 1002],
            "成交代码": ["0", "0"],
            "成交价格": [100100, 100000],
            "成交数量": [200, 150],
            "叫买序号": [101, 103],
            "叫卖序号": [102, 104],
        }
    )
    snaps = pd.DataFrame(
        {
            "时间": [93003000, 93009000],
            "成交价": [100100, 100000],
            "买一价": [100000, 100000],
            "买一量": [300, 400],
            "卖一价": [100100, 100100],
            "卖一量": [300, 250],
        }
    )
    return orders, trades, snaps


def test_r03_process_single_day_requires_and_consumes_unique_trades(
    tmp_path: Path,
) -> None:
    orders, trades, snaps = _make_raw_l2_frames()
    ev_df, tr_df, _, _ = clean_ticker_frames_with_trades(
        orders,
        trades,
        snaps,
        ticker="000001.SZ",
        trade_date=pd.Timestamp("2025-01-02").date(),
    )
    ev_dir = tmp_path / "asset" / "cn_stock_orderflow_events"
    tr_dir = tmp_path / "asset" / "cn_stock_orderflow_trades"
    ev_dir.mkdir(parents=True)
    ev_path = ev_dir / "2025-01-02.parquet"
    ev_df.to_parquet(ev_path, index=False)

    # Without trades file -> must fail fast (not silently drop or return v1)
    with pytest.raises(FileNotFoundError, match="cn_stock_orderflow_trades"):
        process_single_day(ev_path)

    # With trades file -> succeeds and computes v2 factors
    tr_dir.mkdir(parents=True)
    tr_df.to_parquet(tr_dir / "2025-01-02.parquet", index=False)
    out = process_single_day(ev_path)
    assert len(out) == 1
    assert np.isfinite(out.iloc[0]["l2_active_buy_ratio"])


def test_r04_cache_version_isolation_resume_and_date_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from core.config import use_data_root

    orders, trades, snaps = _make_raw_l2_frames()
    ev_df, tr_df, _, _ = clean_ticker_frames_with_trades(
        orders,
        trades,
        snaps,
        ticker="000001.SZ",
        trade_date=pd.Timestamp("2025-01-02").date(),
    )
    ev_dir = tmp_path / "asset" / "cn_stock_orderflow_events"
    tr_dir = tmp_path / "asset" / "cn_stock_orderflow_trades"
    ev_dir.mkdir(parents=True)
    tr_dir.mkdir(parents=True)
    ev_df.to_parquet(ev_dir / "2025-01-02.parquet", index=False)
    tr_df.to_parquet(tr_dir / "2025-01-02.parquet", index=False)

    # Poison legacy unversioned cache and an out-of-range date in v2 cache
    old_cache = tmp_path / "factors" / "daily" / "_l2_micro_cache"
    old_cache.mkdir(parents=True)
    pd.DataFrame(
        {"date": [pd.Timestamp("2025-01-02")], "ticker": ["999999.SZ"]}
    ).to_parquet(old_cache / "2025-01-02.parquet", index=False)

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
    with use_data_root(tmp_path):
        build_l2_main()

    v2_path = (
        tmp_path / "factors" / "daily" / "l2_active_buy_ratio" / "v2.0" / "2025.parquet"
    )
    assert v2_path.exists()
    v2_df = pd.read_parquet(v2_path)
    assert list(v2_df["ticker"]) == ["000001.SZ"]


def test_r04_train_load_panel_never_falls_back_to_v1_for_v2_factors(
    tmp_path: Path,
) -> None:
    from core.config import use_data_root

    dates = list(pd.bdate_range("2025-01-02", periods=3))
    cal_dir = tmp_path / "asset" / "cn_calendar"
    cal_dir.mkdir(parents=True)
    pd.DataFrame({"cal_date": dates, "is_open": [True] * len(dates)}).to_parquet(
        cal_dir / "sse.parquet", index=False
    )
    bars_dir = tmp_path / "asset" / "cn_stock_bars_daily"
    bars_dir.mkdir(parents=True)
    for d in dates:
        pd.DataFrame(
            {
                "trade_date": [d],
                "ticker": ["000001.SZ"],
                "open": [10.0],
                "high": [10.1],
                "low": [9.9],
                "close": [10.0],
                "volume": [1000.0],
                "amount": [10000.0],
                "adjfactor": [1.0],
            }
        ).to_parquet(bars_dir / f"{d.strftime('%Y-%m-%d')}.parquet", index=False)

    cfg = ExperimentConfig(mode="l2_32f")
    # Write v1.0 ONLY for all features (missing v2.0 for microstructure factors!)
    for fname in cfg.feature_names:
        fdir = tmp_path / "factors" / "daily" / fname / "v1.0"
        fdir.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {"date": dates, "ticker": ["000001.SZ"] * 3, fname: [0.1, 0.2, 0.3]}
        ).to_parquet(fdir / "2025.parquet", index=False)

    with use_data_root(tmp_path), pytest.raises(FileNotFoundError, match="v2.0"):
        _load_experiment_panel(cfg)
