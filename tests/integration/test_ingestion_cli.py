"""数据接入编排器与 CLI 脚本（fetch_daily / backfill / cross_check / amazing_pull）集成测试。"""

from __future__ import annotations

import ast
import json
import sys
import types
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pyarrow.parquet as pq
import pytest

from data.dqc.report import build_reference_overrides, load_detail
from data.dqc.severity import DQCBatchReject
from data.ingestion import (
    cross_check_path,
    cross_source_check,
    ingest_table,
    raw_exists,
    respond,
    run_cross_check_for_date,
    run_ingestion,
)
from data.raw import raw_path, save_raw
from data.source_adapter import FetchResult, read_watermark
from data.storage_ops import partition_path
from scripts.ingestion import resolve_tables, resolve_trading_dates
from scripts.ingestion import amazing_pull
from scripts.ingestion import backfill as backfill_cli
from scripts.ingestion import cross_check as cross_check_cli
from scripts.ingestion import fetch_daily as fetch_daily_cli


TRADE_DATE = date(2025, 3, 3)


def _seed_reference_data(data_root: Path, dates: list[date]) -> None:
    """写入规范路径下的日历与前日行情，确保 DQC C01/C02/L02/L07 通过。"""
    cal_dates = sorted(set(dates + [date(2025, 2, 28)]))
    cal_df = pd.DataFrame({"trade_date": cal_dates, "is_open": [True] * len(cal_dates)})
    cal_path = data_root / "asset" / "cn_calendar" / "SSE.parquet"
    cal_path.parent.mkdir(parents=True, exist_ok=True)
    cal_df.to_parquet(cal_path, index=False)


def _tushare_raw_stock(day: date, n: int = 10, *, close: float = 10.0) -> pd.DataFrame:
    ymd = day.strftime("%Y%m%d")
    return pd.DataFrame(
        {
            "ts_code": [f"{i:06d}.SZ" for i in range(1, n + 1)],
            "trade_date": [ymd] * n,
            "open": [close] * n,
            "high": [close + 0.3] * n,
            "low": [close - 0.3] * n,
            "close": [close] * n,
            "vol": [10_000.0] * n,  # 手（×100 = 1_000_000 股）
            "amount": [10_000.0 * close] * n,  # 千元（×1000 = 10_000_000 * close 元）
            "adj_factor": [1.05] * n,
            "suspend_d": [" "] * n,
        }
    )


def _qdc_raw_stock(day: date, n: int = 10, *, close: float = 10.0) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "code": [f"{i:06d}.SZ" for i in range(1, n + 1)],
            "trade_date": [day.strftime("%Y-%m-%d")] * n,
            "open": [close] * n,
            "high": [close + 0.3] * n,
            "low": [close - 0.3] * n,
            "close": [close] * n,
            "volume": [1_000_000] * n,
            "amount": [10_000_000.0 * close] * n,
            "adjfactor": [1.05] * n,
            "is_suspended": [False] * n,
        }
    )


def _straightflush_raw_stock(
    day: date, n: int = 10, *, close: float = 10.0
) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "thscode": [f"{i:06d}.SZ" for i in range(1, n + 1)],
            "trade_date": [day.strftime("%Y-%m-%d")] * n,
            "open_price": [close] * n,
            "high_price": [close + 0.3] * n,
            "low_price": [close - 0.3] * n,
            "close_price": [close] * n,
            "volume": [1_000_000] * n,
            "turnover": [10_000_000.0 * close] * n,
            "adjfactor": [1.05] * n,
            "suspend": [False] * n,
        }
    )


def _dummy_adapter(source: str, df_or_exc):
    adapter = MagicMock()
    adapter.list_datasets.return_value = ["stock", "calendar"]

    def _fetch(dataset: str, trade_date: date, watermark=None):
        if isinstance(df_or_exc, Exception):
            raise df_or_exc
        df = df_or_exc(trade_date) if callable(df_or_exc) else df_or_exc
        return FetchResult(
            df=df,
            source=source,
            dataset=dataset,
            trade_date=trade_date,
            row_count=len(df),
            watermark=trade_date.strftime("%Y-%m-%d"),
        )

    adapter.fetch.side_effect = _fetch
    return adapter


class TestIngestOrchestrator:
    def test_end_to_end_primary_writes_raw_asset_metadata_watermark_and_crosscheck(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        _seed_reference_data(tmp_path, [TRADE_DATE])
        # 预先落地全部备源 raw，验证自动触发交叉校验并写入 cross_check JSON
        qdc_df = _qdc_raw_stock(
            TRADE_DATE, close=10.5
        )  # price diff 0.5 > 0.01 -> ERROR
        save_raw(qdc_df, "qdc", "cn_stock_bars_daily", TRADE_DATE, tmp_path)
        save_raw(
            _qdc_raw_stock(TRADE_DATE, close=10.0).rename(
                columns={"trade_date": "kline_time", "is_suspended": "suspend"}
            ),
            "amazingdata",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )

        adapters = {
            "straightflush": _dummy_adapter("straightflush", _straightflush_raw_stock),
            "qdc": _dummy_adapter("qdc", qdc_df),
        }
        monkeypatch.setattr("data.adapters.get_adapter", lambda src: adapters[src])

        outcome = ingest_table("cn_stock_bars_daily", TRADE_DATE, data_root=tmp_path)
        assert outcome.status == "success"
        assert outcome.source == "straightflush"
        assert outcome.row_count == 10
        assert outcome.fallback_from is None

        # raw 在 DQC 之前先落盘
        assert raw_exists(
            "straightflush", "cn_stock_bars_daily", TRADE_DATE, data_root=tmp_path
        )
        # asset 写入且 Parquet 元数据包含主源血缘
        target = partition_path("cn_stock_bars_daily", TRADE_DATE, tmp_path)
        assert target.exists()
        meta = pq.read_schema(target).metadata
        assert meta[b"source_tag"] == b"straightflush"
        assert b"ingest_time" in meta

        # 水位线已写入
        assert read_watermark(
            "straightflush", "cn_stock_bars_daily", tmp_path
        ) == TRADE_DATE.strftime("%Y-%m-%d")

        # 自动交叉校验报告已落盘且发现 qdc 差异
        assert outcome.cross_check_levels is not None
        assert outcome.cross_check_levels["qdc"] == "ERROR"
        assert outcome.cross_check_levels["amazingdata"] == "silent"
        cc_file = cross_check_path("cn_stock_bars_daily", TRADE_DATE, tmp_path)
        assert cc_file.exists()
        cc_payload = json.loads(cc_file.read_text(encoding="utf-8"))
        assert cc_payload["comparisons"]["qdc"]["level"] == "ERROR"

        # 幂等跳过与 --force 覆盖
        skipped = ingest_table("cn_stock_bars_daily", TRADE_DATE, data_root=tmp_path)
        assert skipped.status == "skipped"
        forced = ingest_table(
            "cn_stock_bars_daily", TRADE_DATE, force=True, data_root=tmp_path
        )
        assert forced.status == "success"

    def test_primary_dqc_reject_falls_back_to_backup_with_backfill_tag(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        _seed_reference_data(tmp_path, [TRADE_DATE])
        # 主源 straightflush 全部 close <= 0 触发 DQC HARD 升级拒收
        bad_sf = _straightflush_raw_stock(TRADE_DATE, close=-1.0)
        good_qdc = _qdc_raw_stock(TRADE_DATE, close=10.0)
        adapters = {
            "straightflush": _dummy_adapter("straightflush", bad_sf),
            "qdc": _dummy_adapter("qdc", good_qdc),
        }
        monkeypatch.setattr("data.adapters.get_adapter", lambda src: adapters[src])

        outcome = ingest_table("cn_stock_bars_daily", TRADE_DATE, data_root=tmp_path)
        assert outcome.status == "success"
        assert outcome.source == "qdc"
        assert outcome.fallback_from == "straightflush"

        # 主源被 DQC 拒收时其 raw 证据仍应保留
        assert raw_path(
            "straightflush", "cn_stock_bars_daily", TRADE_DATE, tmp_path
        ).exists()
        target = partition_path("cn_stock_bars_daily", TRADE_DATE, tmp_path)
        meta = pq.read_schema(target).metadata
        assert meta[b"source_tag"] == b"qdc:backfill"

    def test_from_raw_and_field_override(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        _seed_reference_data(tmp_path, [TRADE_DATE])
        sf_raw = _straightflush_raw_stock(TRADE_DATE, close=10.0)
        sf_raw["adjfactor"] = 1.0  # 将被 override 替换为 qdc 的 1.88
        qdc_raw = _qdc_raw_stock(TRADE_DATE, close=10.0)
        qdc_raw["adjfactor"] = 1.88
        save_raw(sf_raw, "straightflush", "cn_stock_bars_daily", TRADE_DATE, tmp_path)
        save_raw(qdc_raw, "qdc", "cn_stock_bars_daily", TRADE_DATE, tmp_path)

        monkeypatch.setattr(
            "data.ingestion.get_field_overrides",
            lambda _table: {"adjfactor": "qdc"},
        )
        # 确保未调用外部适配器
        monkeypatch.setattr(
            "data.adapters.get_adapter",
            lambda _src: (_ for _ in ()).throw(
                AssertionError("should not fetch online")
            ),
        )

        outcome = ingest_table(
            "cn_stock_bars_daily",
            TRADE_DATE,
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        landed = pd.read_parquet(outcome.asset_path)
        assert landed["adjfactor"].iloc[0] == pytest.approx(1.88)

    def test_unavailable_stock_daily_override_reaches_dqc_and_asset(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        """An optional QDC adjfactor fetch must not bypass the DQC pipeline."""
        _seed_reference_data(tmp_path, [TRADE_DATE])
        adapters = {
            "straightflush": _dummy_adapter("straightflush", _straightflush_raw_stock),
            "qdc": _dummy_adapter("qdc", RuntimeError("QDC unavailable")),
        }
        monkeypatch.setattr("data.adapters.get_adapter", lambda src: adapters[src])

        outcome = ingest_table(
            "cn_stock_bars_daily",
            TRADE_DATE,
            cross_check=False,
            data_root=tmp_path,
        )

        assert outcome.status == "success"
        assert outcome.asset_path is not None and outcome.asset_path.exists()
        detail = load_detail(tmp_path)
        assert not detail.empty
        assert set(detail["table"]) == {"cn_stock_bars_daily"}

    def test_stock_daily_gap_fills_delisted_and_falls_back_to_qdc_adj_factor(
        self, tmp_path: Path
    ):
        _seed_reference_data(tmp_path, [TRADE_DATE])
        # Primary (straightflush): only active ticker 000001.SZ with adjfactor=1.0
        sf_raw = pd.DataFrame(
            {
                "thscode": ["000001.SZ"],
                "trade_date": [TRADE_DATE.strftime("%Y-%m-%d")],
                "open_price": [10.0],
                "high_price": [10.3],
                "low_price": [9.7],
                "close_price": [10.1],
                "volume": [100000],
                "turnover": [1010000.0],
                "suspend": [False],
            }
        )
        # Backup QDC raw: 000001.SZ (active), 000005.SZ (delisted), 200002.SZ (B-share)
        qdc_raw = pd.DataFrame(
            {
                "symbol": ["000001.XSHE", "000005.XSHE", "200002.XSHE"],
                "trade_date": [TRADE_DATE.strftime("%Y-%m-%d")] * 3,
                "open": [99.0, 3.0, 5.0],
                "high": [99.5, 3.1, 5.2],
                "low": [98.5, 2.9, 4.8],
                "close": [99.2, 3.05, 5.1],
                "volume": [999, 50000, 10000],
                "amount": [99999.0, 152500.0, 51000.0],
                "hfq_factor": [112.5, 9.28, 2.0],
            }
        )
        # Backup Tushare raw: includes a delisted .BJ ticker missing from QDC daily
        ts_raw = pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "832317.BJ"],
                "trade_date": [TRADE_DATE.strftime("%Y%m%d")] * 2,
                "open": [88.0, 4.0],
                "high": [89.0, 4.2],
                "low": [87.0, 3.9],
                "close": [88.5, 4.1],
                "vol": [100.0, 200.0],
                "amount": [8850.0, 82.0],
            }
        )
        # Local QDC cn_adj_factor archive covers 832317.BJ even though cn_daily_full omitted it
        adj_dir = tmp_path / "raw" / "QDCData" / "cn_adj_factor" / "full"
        adj_dir.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {
                "symbol": ["832317.XBSE"],
                "d": [date(2020, 1, 1)],
                "hfq_factor": [1.37],
            }
        ).to_parquet(adj_dir / "all.parquet", index=False)

        save_raw(sf_raw, "straightflush", "cn_stock_bars_daily", TRADE_DATE, tmp_path)
        save_raw(qdc_raw, "qdc", "cn_stock_bars_daily", TRADE_DATE, tmp_path)
        save_raw(ts_raw, "tushare", "cn_stock_bars_daily", TRADE_DATE, tmp_path)

        outcome = ingest_table(
            "cn_stock_bars_daily",
            TRADE_DATE,
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        landed = pd.read_parquet(outcome.asset_path).set_index("ticker")
        # B-share dropped; SF active + QDC delisted + Tushare .BJ all present
        assert list(landed.index) == ["000001.SZ", "000005.SZ", "832317.BJ"]
        # SF close (10.1) is NOT overwritten by QDC (99.2)
        assert landed.loc["000001.SZ", "close"] == pytest.approx(10.1)
        # Real QDC adjfactor applied to all rows including .BJ fallback
        assert landed.loc["000001.SZ", "adjfactor"] == pytest.approx(112.5)
        assert landed.loc["000005.SZ", "adjfactor"] == pytest.approx(9.28)
        assert landed.loc["832317.BJ", "adjfactor"] == pytest.approx(1.37)

    def test_tushare_backfill_uses_local_qdc_adj_factor_when_qdc_raw_absent(
        self, tmp_path: Path
    ):
        hist_date = date(2005, 6, 15)
        _seed_reference_data(tmp_path, [hist_date])
        ts_raw = _tushare_raw_stock(hist_date, n=2, close=12.0).drop(
            columns=["adj_factor"]
        )
        save_raw(ts_raw, "tushare", "cn_stock_bars_daily", hist_date, tmp_path)
        adj_dir = tmp_path / "raw" / "QDCData" / "cn_adj_factor" / "full"
        adj_dir.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {
                "symbol": ["000001.XSHE", "000002.XSHE"],
                "d": [date(2005, 1, 1), date(2005, 6, 15)],
                "hfq_factor": [4.56, 7.89],
            }
        ).to_parquet(adj_dir / "all.parquet", index=False)

        outcome = ingest_table(
            "cn_stock_bars_daily",
            hist_date,
            source="tushare",
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        landed = pd.read_parquet(outcome.asset_path).set_index("ticker")
        assert landed.loc["000001.SZ", "adjfactor"] == pytest.approx(4.56)
        assert landed.loc["000002.SZ", "adjfactor"] == pytest.approx(7.89)

    def test_non_dqc_table_validates_schema_and_writes_source_tag(self, tmp_path: Path):
        cal_raw_1 = pd.DataFrame({"date": ["20250228"], "date_ms": [1740672000000]})
        save_raw(cal_raw_1, "straightflush", "cn_calendar", date(2025, 2, 28), tmp_path)
        out_1 = ingest_table(
            "cn_calendar",
            date(2025, 2, 28),
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert out_1.status == "success"
        assert out_1.asset_path == tmp_path / "asset" / "cn_calendar" / "SSE.parquet"
        assert (
            pq.read_schema(out_1.asset_path).metadata[b"source_tag"] == b"straightflush"
        )

        # 再次写入新日期时应增量合并保留历史交易日
        cal_raw_2 = pd.DataFrame({"date": ["20250303"], "date_ms": [1740931200000]})
        save_raw(cal_raw_2, "straightflush", "cn_calendar", TRADE_DATE, tmp_path)
        outcome = ingest_table(
            "cn_calendar",
            TRADE_DATE,
            from_raw=True,
            force=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        cal_df = pd.read_parquet(outcome.asset_path)
        assert list(cal_df["trade_date"]) == [date(2025, 2, 28), TRADE_DATE]

    def test_index_table_fills_missing_nullable_columns(self, tmp_path: Path):
        _seed_reference_data(tmp_path, [TRADE_DATE])
        idx_raw = pd.DataFrame(
            [
                {
                    "ts": 1740988800000,  # 2025-03-03 Asia/Shanghai
                    "symbol": "000300.XSHG",
                    "open": 3900.0,
                    "high": 3920.0,
                    "low": 3880.0,
                    "close": 3910.0,
                    "volume": 1000000,
                    "amount": 5000000000.0,
                }
            ]
        )
        save_raw(
            idx_raw,
            "qdc",
            "cn_stock_index_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        outcome = ingest_table(
            "cn_stock_index_bars_daily",
            TRADE_DATE,
            source="qdc",
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        landed = pd.read_parquet(outcome.asset_path)
        assert set(["pe", "pb", "total_market_cap", "float_market_cap"]) <= set(
            landed.columns
        )

    def test_dqc_reject_propagates_when_explicit_source_fails(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        _seed_reference_data(tmp_path, [TRADE_DATE])
        save_raw(
            _tushare_raw_stock(TRADE_DATE, close=-1.0),
            "tushare",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        with pytest.raises(DQCBatchReject):
            ingest_table(
                "cn_stock_bars_daily",
                TRADE_DATE,
                source="tushare",
                from_raw=True,
                data_root=tmp_path,
            )


class TestCLIScriptsAndHelpers:
    def test_resolve_tables_and_trading_dates(self, tmp_path: Path):
        tables = resolve_tables("bars_daily,cn_stock_bars_daily", group="core")
        assert tables[0] == "cn_calendar"
        assert "cn_stock_bars_daily" in tables
        assert len(tables) == len(set(tables))

        with pytest.raises(ValueError, match="未知"):
            resolve_tables("nonexistent_table_xyz")

        # 真实日历排除休市日（2025-03-04 设为休市）
        cal_df = pd.DataFrame(
            {
                "trade_date": [date(2025, 3, 3), date(2025, 3, 4), date(2025, 3, 5)],
                "is_open": [True, False, True],
            }
        )
        cal_path = tmp_path / "asset" / "cn_calendar" / "SSE.parquet"
        cal_path.parent.mkdir(parents=True, exist_ok=True)
        cal_df.to_parquet(cal_path, index=False)
        days = resolve_trading_dates(
            date(2025, 3, 3), date(2025, 3, 5), data_root=tmp_path
        )
        assert days == [date(2025, 3, 3), date(2025, 3, 5)]

    def test_fetch_daily_and_backfill_cli(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        _seed_reference_data(tmp_path, [date(2025, 3, 3), date(2025, 3, 4)])
        for d in (date(2025, 3, 3), date(2025, 3, 4)):
            save_raw(
                _straightflush_raw_stock(d),
                "straightflush",
                "cn_stock_bars_daily",
                d,
                tmp_path,
            )
            save_raw(_qdc_raw_stock(d), "qdc", "cn_stock_bars_daily", d, tmp_path)

        rc_daily = fetch_daily_cli.main(
            [
                "--date",
                "2025-03-03",
                "--tables",
                "cn_stock_bars_daily",
                "--from-raw",
                "--no-cross-check",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc_daily == 0
        assert partition_path(
            "cn_stock_bars_daily", date(2025, 3, 3), tmp_path
        ).exists()

        rc_backfill = backfill_cli.main(
            [
                "--start",
                "20250303",
                "--end",
                "20250304",
                "--tables",
                "cn_stock_bars_daily",
                "--from-raw",
                "--no-cross-check",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc_backfill == 0
        assert partition_path(
            "cn_stock_bars_daily", date(2025, 3, 4), tmp_path
        ).exists()

        # 非法参数返回 2，缺失 raw 返回 1
        assert (
            fetch_daily_cli.main(["--date", "not-a-date", "--data-root", str(tmp_path)])
            == 2
        )
        assert (
            fetch_daily_cli.main(
                [
                    "--date",
                    "2025-03-05",
                    "--source",
                    "straightflush",
                    "--from-raw",
                    "--data-root",
                    str(tmp_path),
                ]
            )
            == 1
        )
        # 直接测试 run_ingestion(fail_fast=False) 汇总失败条目
        batch = run_ingestion(
            ["cn_stock_bars_daily"],
            [date(2025, 3, 5)],
            source="straightflush",
            from_raw=True,
            data_root=tmp_path,
        )
        assert len(batch) == 1
        assert batch[0].status == "failed"

    def test_cross_check_cli_returns_1_on_error(self, tmp_path: Path):
        save_raw(
            _straightflush_raw_stock(TRADE_DATE, close=10.0),
            "straightflush",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        save_raw(
            _qdc_raw_stock(TRADE_DATE, close=10.0),
            "qdc",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        rc_ok = cross_check_cli.main(
            [
                "--start",
                "2025-03-03",
                "--tables",
                "cn_stock_bars_daily",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc_ok == 0

        # 备源价格偏差超限触发 ERROR -> 退出码 1
        save_raw(
            _qdc_raw_stock(TRADE_DATE, close=11.0),
            "qdc",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        rc_err = cross_check_cli.main(
            ["--start", "2025-03-03", "--data-root", str(tmp_path)]
        )
        assert rc_err == 1
        levels = run_cross_check_for_date(
            "cn_stock_bars_daily", TRADE_DATE, data_root=tmp_path
        )
        assert levels["qdc"] == "ERROR"

    def test_cross_check_handles_nullable_int64_zero_volume(self):
        df_a = pd.DataFrame(
            {
                "ticker": ["510300.SH"],
                "trade_date": [TRADE_DATE],
                "close": [4.0],
                "volume": pd.Series([0], dtype="Int64"),
                "amount": [0.0],
            }
        )
        df_b = df_a.copy()
        res = cross_source_check(
            df_a,
            df_b,
            "cn_etf_bars_daily",
            TRADE_DATE,
            secondary_source="straightflush",
        )
        assert res.matched_rows == 1
        assert res.mismatch_rate == 0.0
        assert respond(res) == "silent"

    def test_cross_check_skips_unavailable_sources_when_fetching_missing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        save_raw(
            _straightflush_raw_stock(TRADE_DATE, close=10.0),
            "straightflush",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        save_raw(
            _qdc_raw_stock(TRADE_DATE, close=10.0),
            "qdc",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )

        def _fake_adapter(source: str):
            if source == "amazingdata":
                raise ModuleNotFoundError("No module named 'AmazingData'")
            raise AssertionError(f"unexpected online fetch for {source}")

        monkeypatch.setattr("data.adapters.get_adapter", _fake_adapter)
        levels = run_cross_check_for_date(
            "cn_stock_bars_daily",
            TRADE_DATE,
            data_root=tmp_path,
            fetch_missing_raw=True,
        )
        assert levels == {"qdc": "silent"}

        # 幂等跳过应兼容 YYYYMMDD 水位线
        from data.source_adapter import write_watermark

        write_watermark("straightflush", "cn_calendar", "20250303", tmp_path)
        (tmp_path / "asset" / "cn_calendar").mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"trade_date": [TRADE_DATE]}).to_parquet(
            tmp_path / "asset" / "cn_calendar" / "SSE.parquet", index=False
        )
        skip_out = ingest_table("cn_calendar", TRADE_DATE, data_root=tmp_path)
        assert skip_out.status == "skipped"


class TestAmazingPullAndAdapters:
    def test_amazing_pull_has_zero_internal_dependencies(self):
        tree = ast.parse(Path(amazing_pull.__file__).read_text(encoding="utf-8"))
        forbidden_roots = {"data", "core", "pandera", "duckdb", "ops", "research"}
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        assert not (imported & forbidden_roots)

    def test_amazing_pull_mock_sdk_writes_raw_and_always_logs_out(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setenv("USER", "demo_user")
        monkeypatch.setenv("PASSWORD", "demo_secret")
        monkeypatch.setenv("HOST", "127.0.0.1")
        monkeypatch.setenv("PORT", "8000")

        logout_calls: list[str | None] = []

        class FakeBaseData:
            def get_calendar(self):
                return ["20250303", "20250304"]

            def get_hist_code_list(self, **_kwargs):
                return ["000001.SZ"]

            def get_option_code_list(self, **_kwargs):
                return [f"100000{i:02d}.SH" for i in range(15)]

        class FakeMarketData:
            def __init__(self, _cal):
                pass

            def query_kline(self, code_list, **_kwargs):
                return {
                    code_list[0]: pd.DataFrame(
                        {
                            "kline_time": ["2025-03-03", "2025-03-04"],
                            "open": [10.0, 10.1],
                            "high": [10.3, 10.4],
                            "low": [9.8, 9.9],
                            "close": [10.2, 10.3],
                            "volume": [100000, 120000],
                            "amount": [1020000.0, 1236000.0],
                        }
                    )
                }

        class FakeInfoData:
            def __init__(self):
                self.batches: list[int] = []

            def get_option_basic_info(self, batch, **_kwargs):
                self.batches.append(len(batch))
                return pd.DataFrame({"MARKET_CODE": list(batch)})

        fake_info = FakeInfoData()
        fake_ad = types.ModuleType("AmazingData")
        fake_ad.constant = SimpleNamespace(
            Period=SimpleNamespace(day=SimpleNamespace(value="day"))
        )
        fake_ad.login = MagicMock()
        fake_ad.logout = MagicMock(
            side_effect=lambda username=None: logout_calls.append(username)
        )
        fake_ad.BaseData = FakeBaseData
        fake_ad.MarketData = FakeMarketData
        fake_ad.InfoData = lambda: fake_info

        monkeypatch.setitem(sys.modules, "AmazingData", fake_ad)

        rc = amazing_pull.main(
            [
                "--tables",
                "cn_calendar,cn_stock_bars_daily,option_basic",
                "--start",
                "2025-03-03",
                "--end",
                "2025-03-04",
                "--data-root",
                str(tmp_path),
                "--local-path",
                str(tmp_path / "cache"),
            ]
        )
        assert rc == 0
        assert logout_calls == ["demo_user"]
        assert (
            tmp_path / "raw" / "amazingdata" / "cn_calendar" / "2025-03-04.parquet"
        ).exists()
        assert (
            tmp_path
            / "raw"
            / "amazingdata"
            / "cn_stock_bars_daily"
            / "2025-03-03.parquet"
        ).exists()
        assert (
            tmp_path
            / "raw"
            / "amazingdata"
            / "cn_stock_bars_daily"
            / "2025-03-04.parquet"
        ).exists()
        assert (
            tmp_path / "raw" / "amazingdata" / "option_basic" / "2025-03-04.parquet"
        ).exists()
        # 15 个期权代码必须分为 10 + 5 两批查询
        assert fake_info.batches == [10, 5]
        wm = json.loads(
            (tmp_path / "raw" / "amazingdata" / ".watermarks.json").read_text(
                encoding="utf-8"
            )
        )
        assert wm["cn_stock_bars_daily"] == "2025-03-04"

    def test_amazing_pull_calendar_integer_dates_and_default_cache_under_raw(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setenv("USER", "demo_user")
        monkeypatch.setenv("PASSWORD", "demo_secret")
        monkeypatch.setenv("HOST", "127.0.0.1")
        monkeypatch.setenv("PORT", "8000")

        class IntCalendarBaseData:
            def get_calendar(self):
                return [19901219, 20261112, 20261113, "2026-11-16", 20261117.0]

        class DummyMarketData:
            def __init__(self, _cal):
                pass

        class DummyInfoData:
            pass

        fake_ad = types.ModuleType("AmazingData")
        fake_ad.constant = SimpleNamespace(
            Period=SimpleNamespace(day=SimpleNamespace(value="day"))
        )
        fake_ad.login = MagicMock()
        fake_ad.logout = MagicMock()
        fake_ad.BaseData = IntCalendarBaseData
        fake_ad.MarketData = DummyMarketData
        fake_ad.InfoData = DummyInfoData
        monkeypatch.setitem(sys.modules, "AmazingData", fake_ad)

        rc = amazing_pull.main(
            [
                "--tables",
                "cn_calendar",
                "--date",
                "2026-11-13",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc == 0
        cal_out = (
            tmp_path / "raw" / "amazingdata" / "cn_calendar" / "2026-11-13.parquet"
        )
        assert cal_out.exists()
        df = pd.read_parquet(cal_out)
        assert list(pd.to_datetime(df["trade_date"]).dt.date) == [date(2026, 11, 13)]
        assert (tmp_path / "raw" / "amazingdata" / "_cache").is_dir()
        assert not (tmp_path / "amazingdata_cache").exists()

        # _pull_calendar 直接兼容整型 / 浮点 / ISO 字符串
        win = amazing_pull._pull_calendar(
            IntCalendarBaseData(), date(2026, 11, 12), date(2026, 11, 17)
        )
        assert list(win["trade_date"]) == [
            date(2026, 11, 12),
            date(2026, 11, 13),
            date(2026, 11, 16),
            date(2026, 11, 17),
        ]

    def test_amazingdata_normalizer_supports_etf_and_int_calendar(self):
        from data.normalizers.amazingdata_normalizer import normalize

        etf_raw = pd.DataFrame(
            {
                "code": ["510300.SH"],
                "kline_time": ["2026-11-13"],
                "open": [4.0],
                "high": [4.1],
                "low": [3.9],
                "close": [4.05],
                "volume": [1000],
                "amount": [4050.0],
            }
        )
        etf_norm = normalize("etf", etf_raw)
        assert len(etf_norm) == 1
        assert etf_norm["ticker"].iloc[0] == "510300.SH"

        cal_norm = normalize(
            "calendar", pd.DataFrame({"cal_date": [20261113, "20261116"]})
        )
        assert list(cal_norm["trade_date"]) == [date(2026, 11, 13), date(2026, 11, 16)]

    def test_tushare_enrichment_and_canonical_reference_overrides(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        from data.adapters.tushare_adapter import TushareAdapter

        # 测试 TushareAdapter 自动合并 adj_factor 与 suspend_d
        fake_pro = MagicMock()
        fake_pro.daily.return_value = pd.DataFrame(
            {"ts_code": ["000001.SZ"], "trade_date": ["20250303"], "close": [10.0]}
        )
        fake_pro.adj_factor.return_value = pd.DataFrame(
            {"ts_code": ["000001.SZ"], "trade_date": ["20250303"], "adj_factor": [1.25]}
        )
        fake_pro.suspend_d.return_value = pd.DataFrame(
            {"ts_code": ["000001.SZ"], "suspend_type": ["S"]}
        )
        adapter = TushareAdapter(secrets_path=tmp_path / "missing.env")
        fake_env = tmp_path / "tushare.env"
        fake_env.write_text("TUSHARE_TOKEN=fake_secret_from_file\n", encoding="utf-8")
        adapter_env = TushareAdapter(secrets_path=fake_env)
        assert adapter_env._resolve_token() == "fake_secret_from_file"

        monkeypatch.setattr("tushare.pro_api", lambda _tok: fake_pro)
        res = adapter.fetch("stock", TRADE_DATE)
        assert res.df["adj_factor"].iloc[0] == pytest.approx(1.25)
        assert res.df["suspend_d"].iloc[0] == "S"

        # 测试 build_reference_overrides 优先识别 51 表规范路径
        _seed_reference_data(tmp_path, [TRADE_DATE])
        ind_path = tmp_path / "asset" / "cn_stock_industry" / "industry.parquet"
        ind_path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"ticker": ["000001.SZ"], "industry": ["银行"]}).to_parquet(
            ind_path, index=False
        )
        ov = build_reference_overrides(tmp_path, "cn_stock_bars_daily", TRADE_DATE)
        assert TRADE_DATE.isoformat() in ov["calendar_dates"]
        assert "000001.SZ" in ov["universe"]

    def test_scheduler_fetch_stock_daily_targets_new_cli(
        self, monkeypatch: pytest.MonkeyPatch
    ):
        import ops.scheduler as scheduler

        captured: list[list[str]] = []

        def fake_run(cmd, **_kwargs):
            captured.append(list(cmd))
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        monkeypatch.setattr(scheduler.subprocess, "run", fake_run)
        summary = scheduler.fetch_stock_daily()
        assert summary == "fetch_stock_daily exited 0"
        assert len(captured) == 1
        assert captured[0][0] == sys.executable
        assert captured[0][1].endswith("scripts/ingestion/fetch_daily.py")
        assert captured[0][2:] == ["--tables", "cn_stock_bars_daily"]

    def test_etf_sparse_null_ohlc_drops_without_fallback_and_high_null_falls_back(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        _seed_reference_data(tmp_path, [date(2026, 11, 13)])
        date_ms = 1794528000000  # 2026-11-13 Asia/Shanghai
        n = 10
        qdc_sparse = pd.DataFrame(
            {
                "symbol": [f"5100{i:02d}.XSHG" for i in range(n)],
                "ts": [date_ms] * n,
                "open": [float("nan")] + [2.5] * (n - 1),
                "high": [float("nan")] + [2.6] * (n - 1),
                "low": [float("nan")] + [2.4] * (n - 1),
                "close": [2.44] + [2.55] * (n - 1),
                "volume": [0] + [100000] * (n - 1),
                "amount": [0] + [255000] * (n - 1),  # 整型成交额同时验证转 float64
            }
        )
        ad_backup = pd.DataFrame(
            {
                "code": [f"5100{i:02d}.SH" for i in range(n)],
                "kline_time": ["2026-11-13"] * n,
                "open": [2.44] + [2.5] * (n - 1),
                "high": [2.44] + [2.6] * (n - 1),
                "low": [2.44] + [2.4] * (n - 1),
                "close": [2.44] + [2.55] * (n - 1),
                "volume": [0] + [100000] * (n - 1),
                "amount": [0.0] + [255000.0] * (n - 1),
            }
        )
        save_raw(
            qdc_sparse,
            "qdc",
            "cn_etf_bars_daily",
            date(2026, 11, 13),
            tmp_path,
        )
        save_raw(
            ad_backup, "amazingdata", "cn_etf_bars_daily", date(2026, 11, 13), tmp_path
        )

        outcome = ingest_table(
            "cn_etf_bars_daily",
            date(2026, 11, 13),
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        assert outcome.source == "qdc"
        assert outcome.fallback_from is None
        assert outcome.row_count == 9
        meta = pq.read_schema(outcome.asset_path).metadata
        assert meta[b"source_tag"] == b"qdc"

        # 超过 20%（3/10 = 30%）时应拒收并回退至备源 amazingdata:backfill
        qdc_corrupt = qdc_sparse.copy()
        qdc_corrupt.loc[:2, "open"] = float("nan")
        save_raw(
            qdc_corrupt,
            "qdc",
            "cn_etf_bars_daily",
            date(2026, 11, 13),
            tmp_path,
        )
        fb = ingest_table(
            "cn_etf_bars_daily",
            date(2026, 11, 13),
            from_raw=True,
            force=True,
            cross_check=False,
            data_root=tmp_path,
        )
        assert fb.status == "success"
        assert fb.source == "amazingdata"
        assert fb.fallback_from == "qdc"
        assert (
            pq.read_schema(fb.asset_path).metadata[b"source_tag"]
            == b"amazingdata:backfill"
        )

    def test_etf_field_overrides_ad_volume_amount_qdc_close_and_skips_open(
        self, tmp_path: Path
    ):
        trade_day = date(2022, 8, 22)
        _seed_reference_data(tmp_path, [trade_day])
        date_ms = 1661097600000  # 2022-08-22 00:00:00 Asia/Shanghai
        qdc_raw = pd.DataFrame(
            {
                "symbol": ["511830.XSHG", "510300.XSHG"],
                "ts": [date_ms, date_ms],
                "open": [99.995, 4.000],
                "high": [100.000, 4.050],
                "low": [99.990, 3.980],
                "close": [99.995, 4.020],
                "volume": [0, 10000],  # QDC 整百截断
                "amount": [1000.0, 40200.0],  # QDC 整数元近似
            }
        )
        ad_raw = pd.DataFrame(
            {
                "code": ["511830.SH", "510300.SH"],
                "kline_time": ["2022-08-22", "2022-08-22"],
                "open": [0.0, 4.000],  # AD open=0 缺陷，asset 保留 QDC 且跨源跳过
                "high": [100.000, 4.050],
                "low": [99.990, 3.980],
                "close": [99.995, 4.020],
                "volume": [10, 10050],  # AD 精确成交量
                "amount": [999.95, 40401.25],  # AD 精确成交额
            }
        )
        ts_raw = pd.DataFrame(
            {
                "ts_code": ["511830.SH", "510300.SH"],
                "trade_date": ["20220822", "20220822"],
                "open": [99.995, 4.000],
                "high": [100.000, 4.050],
                "low": [99.990, 3.980],
                "close": [99.995, 4.020],
                "vol": [0.1, 100.5],  # Tushare 手（*100 -> 10, 10050）
                "amount": [0.99995, 40.40125],  # Tushare 千元（*1000）
                "adj_factor": [
                    1.05,
                    1.15,
                ],  # 主源 QDC 无实复权因子时应自动跳过 adjfactor 比对
            }
        )
        save_raw(qdc_raw, "qdc", "cn_etf_bars_daily", trade_day, tmp_path)
        save_raw(ad_raw, "amazingdata", "cn_etf_bars_daily", trade_day, tmp_path)
        save_raw(ts_raw, "tushare", "cn_etf_bars_daily", trade_day, tmp_path)

        outcome = ingest_table(
            "cn_etf_bars_daily",
            trade_day,
            from_raw=True,
            cross_check=True,
            data_root=tmp_path,
        )
        assert outcome.status == "success"
        assert outcome.source == "qdc"
        assert outcome.cross_check_levels == {
            "amazingdata": "silent",
            "tushare": "silent",
        }

        landed = (
            pd.read_parquet(outcome.asset_path)
            .sort_values("ticker")
            .reset_index(drop=True)
        )
        assert list(landed["ticker"]) == ["510300.SH", "511830.SH"]
        # open/close 保持 QDC（511830.SH 未被 AD 的 0.0 污染）
        assert landed.loc[1, "open"] == pytest.approx(99.995)
        assert landed.loc[1, "close"] == pytest.approx(99.995)
        # volume/amount 使用 AD 精确值
        assert list(landed["volume"]) == [10050, 10]
        assert list(landed["amount"]) == [
            pytest.approx(40401.25),
            pytest.approx(999.95),
        ]

    def test_cross_check_explicit_sources_and_synthetic_adjfactor_skip(
        self, tmp_path: Path
    ):
        save_raw(
            _straightflush_raw_stock(TRADE_DATE, close=10.0),
            "straightflush",
            "cn_stock_bars_daily",
            TRADE_DATE,
            tmp_path,
        )
        qdc_with_adj = _qdc_raw_stock(TRADE_DATE, close=10.0).copy()
        qdc_with_adj["hfq_factor"] = 2.5
        save_raw(qdc_with_adj, "qdc", "cn_stock_bars_daily", TRADE_DATE, tmp_path)
        # Tushare 无 adj_factor 列（仅默认 1.0），通过 --sources tushare 显式校验应跳过 adjfactor
        ts_no_adj = _tushare_raw_stock(TRADE_DATE, close=10.0).drop(
            columns=["adj_factor"]
        )
        save_raw(ts_no_adj, "tushare", "cn_stock_bars_daily", TRADE_DATE, tmp_path)

        rc = cross_check_cli.main(
            [
                "--start",
                TRADE_DATE.isoformat(),
                "--tables",
                "cn_stock_bars_daily",
                "--sources",
                "tushare",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc == 0
        payload = json.loads(
            cross_check_path("cn_stock_bars_daily", TRADE_DATE, tmp_path).read_text(
                encoding="utf-8"
            )
        )
        assert set(payload["comparisons"]) == {"tushare"}
        assert payload["comparisons"]["tushare"]["level"] == "silent"

    def test_amazing_pull_supports_index_table(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setenv("USER", "demo_user")
        monkeypatch.setenv("PASSWORD", "demo_secret")
        monkeypatch.setenv("HOST", "127.0.0.1")
        monkeypatch.setenv("PORT", "8000")

        seen_sec_types: list[str] = []

        class IndexBaseData:
            def get_calendar(self):
                return [20261113]

            def get_code_list(self, security_type=None):
                seen_sec_types.append(str(security_type))
                return ["000300.SH"]

        class IndexMarketData:
            def __init__(self, _cal):
                pass

            def query_kline(self, code_list, **_kwargs):
                return {
                    code_list[0]: pd.DataFrame(
                        {
                            "kline_time": ["2026-11-13"],
                            "open": [4000.0],
                            "high": [4020.0],
                            "low": [3990.0],
                            "close": [4016.29],
                            "volume": [179341998],
                            "amount": [460245657530.9],
                        }
                    )
                }

        fake_ad = types.ModuleType("AmazingData")
        fake_ad.constant = SimpleNamespace(
            Period=SimpleNamespace(day=SimpleNamespace(value="day"))
        )
        fake_ad.login = MagicMock()
        fake_ad.logout = MagicMock()
        fake_ad.BaseData = IndexBaseData
        fake_ad.MarketData = IndexMarketData
        fake_ad.InfoData = lambda: object()
        monkeypatch.setitem(sys.modules, "AmazingData", fake_ad)

        rc = amazing_pull.main(
            [
                "--tables",
                "cn_stock_index_bars_daily",
                "--date",
                "2026-11-13",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc == 0
        assert seen_sec_types == ["EXTRA_INDEX_A"]
        assert (
            tmp_path
            / "raw"
            / "amazingdata"
            / "cn_stock_index_bars_daily"
            / "2026-11-13.parquet"
        ).exists()

    def test_amazing_pull_minute_uses_hist_code_list_and_chunks(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setenv("USER", "demo_user")
        monkeypatch.setenv("PASSWORD", "demo_secret")
        monkeypatch.setenv("HOST", "127.0.0.1")
        monkeypatch.setenv("PORT", "8000")

        hist_calls: list[tuple[str, int, int]] = []
        query_calls: list[tuple[int, int, tuple[str, ...]]] = []

        class MinuteBaseData:
            def get_calendar(self):
                return [20130104, 20130107, 20130108]

            def get_hist_code_list(
                self,
                security_type=None,
                start_date=None,
                end_date=None,
                local_path=None,
            ):
                hist_calls.append((str(security_type), int(start_date), int(end_date)))
                return ["000001.SZ", "000004.SZ"]

            def get_code_list(self, security_type=None):
                raise AssertionError("minute must prefer get_hist_code_list")

        class MinuteMarketData:
            def __init__(self, _cal):
                pass

            def query_kline(self, code_list, begin_date=None, end_date=None, **_kwargs):
                query_calls.append((int(begin_date), int(end_date), tuple(code_list)))
                dates_by_window = {
                    (20130104, 20130107): [
                        "2013-01-04 09:31:00",
                        "2013-01-07 09:31:00",
                    ],
                    (20130108, 20130108): ["2013-01-08 09:31:00"],
                }
                times = dates_by_window[(int(begin_date), int(end_date))]
                return {
                    code: pd.DataFrame(
                        {
                            "kline_time": times,
                            "open": [10.0] * len(times),
                            "high": [10.2] * len(times),
                            "low": [9.9] * len(times),
                            "close": [10.1] * len(times),
                            "volume": [1000] * len(times),
                            "amount": [10100.0] * len(times),
                        }
                    )
                    for code in code_list
                }

        fake_ad = types.ModuleType("AmazingData")
        fake_ad.constant = SimpleNamespace(
            Period=SimpleNamespace(
                day=SimpleNamespace(value="day"),
                min1=SimpleNamespace(value="min1"),
            )
        )
        fake_ad.login = MagicMock()
        fake_ad.logout = MagicMock()
        fake_ad.BaseData = MinuteBaseData
        fake_ad.MarketData = MinuteMarketData
        fake_ad.InfoData = lambda: object()
        monkeypatch.setitem(sys.modules, "AmazingData", fake_ad)

        rc = amazing_pull.main(
            [
                "--tables",
                "cn_stock_bars_minute",
                "--start",
                "2013-01-04",
                "--end",
                "2013-01-08",
                "--chunk-days",
                "2",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc == 0
        assert hist_calls == [
            ("EXTRA_STOCK_A", 20130104, 20130107),
            ("EXTRA_STOCK_A", 20130108, 20130108),
        ]
        assert len(query_calls) == 2
        for day_s in ("2013-01-04", "2013-01-07", "2013-01-08"):
            out = (
                tmp_path
                / "raw"
                / "amazingdata"
                / "cn_stock_bars_minute"
                / f"{day_s}.parquet"
            )
            assert out.exists()
            df_day = pd.read_parquet(out)
            assert set(df_day["code"]) == {"000001.SZ", "000004.SZ"}

        # 再次执行不传 --force 应整块跳过、不再查询 SDK
        query_calls.clear()
        rc2 = amazing_pull.main(
            [
                "--tables",
                "cn_stock_bars_minute",
                "--start",
                "2013-01-04",
                "--end",
                "2013-01-08",
                "--chunk-days",
                "2",
                "--data-root",
                str(tmp_path),
            ]
        )
        assert rc2 == 0
        assert query_calls == []

    def test_stock_k02_missing_amount_repaired_from_local_akshare_raw(
        self, tmp_path: Path
    ):
        trade_day = date(1993, 12, 23)
        _seed_reference_data(tmp_path, [trade_day])

        # 4 rows: 3 have NaN/0 amount (>5% threshold -> would reject K02 without repair),
        # 2 of those exist in local akshare raw, 1 remains missing in backup -> 0/4 or 1/4...
        # Use 25 rows where 3 have NaN amount (12% > 5%) and 2 are repaired by akshare (leaving 1/25 = 4% <= 5% dropped cleanly)
        n = 25
        ts_raw = _tushare_raw_stock(trade_day, n=n, close=8.0)
        ts_raw.loc[0, "amount"] = float("nan")
        ts_raw.loc[1, "amount"] = 0.0
        ts_raw.loc[2, "amount"] = float("nan")
        save_raw(ts_raw, "tushare", "cn_stock_bars_daily", trade_day, tmp_path)

        ak_raw = pd.DataFrame(
            {
                "日期": ["1993-12-23", "1993-12-23"],
                "股票代码": ["000001", "000002"],
                "开盘": [9.99, 9.99],  # 仅补 amount，不得覆盖 OHLC/volume
                "收盘": [9.99, 9.99],
                "最高": [9.99, 9.99],
                "最低": [9.99, 9.99],
                "成交量": [100, 200],
                "成交额": [8123456.0, 8234567.0],
                "换手率": [1.0, 1.0],
            }
        )
        save_raw(ak_raw, "akshare", "cn_stock_bars_daily", trade_day, tmp_path)

        outcome = ingest_table(
            "cn_stock_bars_daily",
            trade_day,
            source="tushare",
            from_raw=True,
            cross_check=False,
            data_root=tmp_path,
            run_type="backfill",
        )
        assert outcome.status == "success"
        assert outcome.row_count == 24
        landed = pd.read_parquet(outcome.asset_path)
        assert len(landed) == 24
        assert "000003.SZ" not in set(landed["ticker"])
        r1 = landed.loc[landed["ticker"] == "000001.SZ"].iloc[0]
        r2 = landed.loc[landed["ticker"] == "000002.SZ"].iloc[0]
        assert r1["amount"] == pytest.approx(8123456.0)
        assert r2["amount"] == pytest.approx(8234567.0)
        # OHLC / volume / adjfactor 严格保留 tushare 原值
        assert r1["close"] == pytest.approx(8.0)
        assert int(r1["volume"]) == 1_000_000
        assert r1["adjfactor"] == pytest.approx(1.05)
        # 原始 tushare raw 保持不可变
        raw_after = pd.read_parquet(
            raw_path("tushare", "cn_stock_bars_daily", trade_day, tmp_path)
        )
        assert pd.isna(raw_after.loc[0, "amount"])
        assert raw_after.loc[1, "amount"] == 0.0
