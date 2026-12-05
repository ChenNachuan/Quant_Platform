"""Unit and round-trip tests for Momentum20D factor pipeline."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

from data.data_api import DataAPI
from factor_library.stock.momentum import Momentum20D
from research.factor.interface import validate_output
from research.factor.runtime import FactorDAG, compute_factor
from research.factor.storage import (
    load_factor as load_factor_storage,
    save_factor_append,
    save_factor_full,
)


def _make_bars(
    tickers: list[str],
    n_days: int = 35,
    start: str = "2024-01-02",
    with_adjfactor: bool = True,
) -> pd.DataFrame:
    dates = pd.bdate_range(start, periods=n_days)
    frames = []
    for idx, ticker in enumerate(tickers):
        step = np.arange(n_days, dtype="float64")
        close = (10.0 + idx * 5.0) * np.exp(0.01 * (idx + 1) * step)
        df = pd.DataFrame(
            {
                "date": dates,
                "ticker": ticker,
                "open": close,
                "high": close,
                "low": close,
                "close": close,
                "volume": 1000,
                "amount": close * 1000,
            }
        )
        if with_adjfactor:
            df["adjfactor"] = 1.0 + 0.1 * idx
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


class TestMomentum20D:
    def test_metadata_and_contract(self):
        factor = Momentum20D()
        assert factor.name == "momentum_20d"
        assert factor.category == "time_series"
        assert factor.frequency == "daily"
        assert factor.version == "1.0"
        assert factor.depends_on() == ["cn_stock_bars_daily"]

        bars = _make_bars(["000001.SZ", "600000.SH"], n_days=25)
        out = factor.compute({"cn_stock_bars_daily": bars})
        validate_output(factor, out)
        assert list(out.columns) == ["date", "ticker", "momentum_20d"]

    def test_formula_accuracy_and_no_cross_ticker_leakage(self):
        tickers = ["000001.SZ", "600000.SH"]
        bars = _make_bars(tickers, n_days=30, with_adjfactor=False)
        # Deliberately shuffle input order to ensure compute() sorts per ticker
        shuffled = bars.sample(frac=1.0, random_state=42).reset_index(drop=True)

        factor = Momentum20D()
        out = factor.compute({"cn_stock_bars_daily": shuffled})

        for ticker in tickers:
            sub_out = out[out["ticker"] == ticker].sort_values("date")
            sub_in = bars[bars["ticker"] == ticker].sort_values("date")
            expected = sub_in["close"] / sub_in["close"].shift(20) - 1.0
            assert sub_out["momentum_20d"].iloc[:20].isna().all()
            np.testing.assert_allclose(
                sub_out["momentum_20d"].iloc[20:].to_numpy(),
                expected.iloc[20:].to_numpy(),
                rtol=0.0,
                atol=1e-12,
            )

    def test_adjfactor_handles_split_smoothly(self):
        dates = pd.bdate_range("2024-01-02", periods=25)
        close = np.full(25, 20.0)
        adj = np.ones(25)
        # Simulate a 2-for-1 stock split on day 15: raw close halves, adjfactor doubles
        close[15:] = 10.0
        adj[15:] = 2.0

        bars = pd.DataFrame(
            {
                "date": dates,
                "ticker": "000001.SZ",
                "close": close,
                "adjfactor": adj,
            }
        )
        out = Momentum20D().compute({"cn_stock_bars_daily": bars})
        # Adjusted price is constant 20.0 across the split, so 20d momentum == 0.0
        np.testing.assert_allclose(
            out["momentum_20d"].iloc[20:].to_numpy(),
            np.zeros(5),
            rtol=0.0,
            atol=1e-12,
        )

    def test_empty_input_returns_empty_contract_frame(self):
        empty = pd.DataFrame(columns=["date", "ticker", "close", "adjfactor"])
        out = Momentum20D().compute({"cn_stock_bars_daily": empty})
        assert out.empty
        assert list(out.columns) == ["date", "ticker", "momentum_20d"]

    def test_end_to_end_dag_storage_append_and_duckdb_roundtrip(self, tmp_path: Path):
        (tmp_path / "asset").mkdir(parents=True, exist_ok=True)
        bars = _make_bars(["000001.SZ", "000002.SZ"], n_days=40, start="2024-01-02")

        def loader(table_name: str, start: str, end: str) -> pd.DataFrame:
            assert table_name == "cn_stock_bars_daily"
            d = pd.to_datetime(bars["date"])
            return bars.loc[
                (d >= pd.to_datetime(start)) & (d <= pd.to_datetime(end))
            ].copy()

        dag = FactorDAG(data_loader=loader)
        factor = Momentum20D()
        dag.register(factor)

        base_dir = tmp_path / "factors"
        all_dates = sorted(bars["date"].dt.date.unique())
        split_date = all_dates[29].isoformat()
        end_date = all_dates[-1].isoformat()
        start_date = all_dates[0].isoformat()

        # 1. Full write up to split_date
        full_res = compute_factor(dag, "momentum_20d", start_date, split_date)
        save_factor_full(factor, full_res, base_dir=base_dir)

        meta_path = base_dir / "daily" / "momentum_20d" / "v1.0" / "metadata.json"
        meta_full = json.loads(meta_path.read_text(encoding="utf-8"))
        created_at_initial = meta_full["created_at"]
        assert meta_full["row_count"] == 60

        # 2. Append write for tail dates (with warmup over full history, sliced to tail)
        tail_full = compute_factor(dag, "momentum_20d", start_date, end_date)
        tail_slice = tail_full[
            pd.to_datetime(tail_full["date"]).dt.date > all_dates[29]
        ].reset_index(drop=True)
        save_factor_append(factor, tail_slice, base_dir=base_dir)

        meta_append = json.loads(meta_path.read_text(encoding="utf-8"))
        assert meta_append["created_at"] == created_at_initial
        assert meta_append["row_count"] == 80
        assert meta_append["date_range"][1] == end_date

        # 3. Verify storage load_factor vs DuckDB DataAPI load_factor parity
        storage_df = load_factor_storage(
            "momentum_20d",
            start_date,
            end_date,
            version="1.0",
            base_dir=base_dir,
            frequency="daily",
        )
        assert len(storage_df) == 80

        with DataAPI(data_root=tmp_path, read_only=False) as api:
            api.register_views()
            duckdb_df = api.load_factor(
                "momentum_20d", start=start_date, end=end_date, freq="daily"
            )

        assert len(duckdb_df) == len(storage_df)
        np.testing.assert_allclose(
            storage_df["momentum_20d"].to_numpy(),
            duckdb_df["momentum_20d"].to_numpy(),
            rtol=0.0,
            atol=1e-12,
            equal_nan=True,
        )
