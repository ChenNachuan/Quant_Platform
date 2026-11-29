"""02-stock-index-and-board 三张静态/权重表的单元测试：

1. ``cn_stock_industry``：QDC 申万 + 通达信融合、Tushare ``index_member_all`` 标准化与 schema 校验；
2. ``cn_stock_index_weights``：QDC / Tushare 指数代码与成分股规范化、年度分片 ``{year}.parquet`` 追加幂等、``cross_source_check`` 三键合并比对；
3. ``cn_stock_index_basic``：Tushare 六市场分页、QDC 申万档案（丢弃 ``.TI``）、StraightFlush ``a-share-index``（丢弃 ``.TI``）；
4. ``build_reference_overrides`` 回归保护：``cn_stock_industry`` 不抢占 ``cn_stock_basic`` 股票全市场宇宙，``cn_stock_index_basic`` 不触发 ``cn_stock_index_bars_daily`` 的 ``C02_COVERAGE`` 误报。
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from data.adapters.qdc_adapter import QdcAdapter
from data.adapters.straightflush_adapter import StraightFlushAdapter
from data.adapters.tushare_adapter import TushareAdapter
from data.dqc.report import build_reference_overrides
from data.ingestion import _already_ingested, cross_source_check, ingest_table
from data.normalizers import normalize
from data.storage_ops import (
    is_multi_date_partition,
    is_yearly_partition,
    partition_path,
)
from data.storage_schema import SCHEMA


TRADE_DAY = date(2026, 10, 30)


class TestQdcNormalizersForIndexAndIndustry:
    def test_qdc_industry_merges_sw_and_tdx_and_filters_invalid(self):
        raw = pd.DataFrame(
            {
                "_classification_src": ["sw", "sw", "sw", "tdx", "tdx", "tdx"],
                "ts_code": [
                    "000001.SZ",
                    "T00018.SH",
                    "600519.SH",
                    None,
                    None,
                    None,
                ],
                "symbol": [
                    None,
                    None,
                    None,
                    "000001.XSHE",
                    "920000.XSHE",
                    "900901.XSHG",
                ],
                "is_new": ["Y", "Y", "N", None, None, None],
                "l1_name": ["银行", "综合", "食品饮料", "金融", "农林牧渔", "B股"],
                "l2_name": ["股份制银行", "综合II", "白酒", "银行", None, "B股"],
                "l3_name": ["股份制银行III", None, "白酒III", "全国银行", None, None],
                "in_date": ["2021-12-13", "2020-01-01", "2010-01-01", None, None, None],
                "snapshot_date": [
                    None,
                    None,
                    None,
                    "2026-11-03",
                    "2026-11-03",
                    "2026-11-03",
                ],
            }
        )
        out = normalize("qdc", raw, dataset="industry")
        assert list(zip(out["ticker"], out["classification"])) == [
            ("000001.SZ", "sw"),
            ("000001.SZ", "tdx"),
        ]
        assert out.loc[0, "industry_l1"] == "银行"
        assert out.loc[1, "industry_l3"] == "全国银行"
        SCHEMA["cn_stock_industry"].validate(out)

    def test_qdc_index_weights_normalizes_codes_and_filters_invalid(self):
        raw = pd.DataFrame(
            {
                "index_code": ["000300", "932000", "990018", "399001"],
                "component_code": [
                    "000001.XSHE",
                    "920000.XSHE",
                    "600000.XSHG",
                    "900901.XSHG",
                ],
                "trade_date": ["2026-10-30"] * 4,
                "weight": [1.25, 0.42, 0.5, 0.1],
                "in_date": ["2010-01-04", "2021-12-13", None, None],
                "out_date": [None, None, None, None],
            }
        )
        out = normalize("qdc", raw, dataset="index_weights")
        assert list(out["index_code"]) == ["000300.SH", "932000.CSI"]
        assert list(out["ticker"]) == ["000001.SZ", "920000.BJ"]
        assert out["weight"].tolist() == pytest.approx([1.25, 0.42])
        SCHEMA["cn_stock_index_weights"].validate(out)

    def test_qdc_index_basic_keeps_sw_and_drops_ti(self):
        raw = pd.DataFrame(
            {
                "_src_kind": ["sw", "ths", "ths"],
                "index_code": ["801010.SI", None, None],
                "index_name": ["农林牧渔", None, None],
                "index_type": ["申万一级", None, None],
                "ts_code": [None, "885909.TI", "HSI.HK"],
                "name": [None, "人工智能", "恒生指数"],
                "type": [None, "N", "I"],
                "exchange": [None, "A", "HK"],
            }
        )
        out = normalize("qdc", raw, dataset="index_basic")
        assert list(out["ticker"]) == ["801010.SI"]
        assert list(out["category"]) == ["申万一级"]
        assert list(out["publisher"]) == ["申万宏源研究所"]
        SCHEMA["cn_stock_index_basic"].validate(out)


class TestTushareAndSfNormalizersForIndexAndIndustry:
    def test_tushare_index_basic_industry_and_weights(self):
        ib_raw = pd.DataFrame(
            {
                "ts_code": ["000510.CSI", "932000.CSI", "000300.SH", "885909.TI"],
                "name": ["中证A500", "中证2000", "沪深300", "同花顺概念"],
                "category": ["主题指数", "规模指数", "规模指数", "概念指数"],
                "publisher": ["中证公司", "中证公司", "中证公司", "同花顺"],
                "base_date": ["20041231", "20131231", "20041231", "20200101"],
                "base_point": [0.0, 1000.0, 1000.0, 1000.0],
                "list_date": ["20240923", "20230811", "20050408", "20200101"],
            }
        )
        ib_out = normalize("tushare", ib_raw, dataset="index_basic")
        assert list(ib_out["ticker"]) == ["000300.SH", "000510.SH", "932000.CSI"]
        assert pd.isna(
            ib_out.loc[ib_out["ticker"] == "000510.SH", "base_point"].iloc[0]
        )
        SCHEMA["cn_stock_index_basic"].validate(ib_out)

        ind_raw = pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "600519.SH", "900901.SH"],
                "l1_name": ["银行", "食品饮料", "综合"],
                "l2_name": ["股份制银行", "白酒", "综合II"],
                "l3_name": ["股份制银行III", "", "综合III"],
                "in_date": ["20211213", "20010827", "19920327"],
                "is_new": ["Y", "N", "Y"],
            }
        )
        ind_out = normalize("tushare", ind_raw, dataset="industry")
        assert list(ind_out["ticker"]) == ["000001.SZ"]
        assert ind_out.loc[0, "classification"] == "sw"
        SCHEMA["cn_stock_industry"].validate(ind_out)

        w_raw = pd.DataFrame(
            {
                "index_code": ["000510.CSI", "932000.CSI"],
                "con_code": ["000001.SZ", "920000.BJ"],
                "trade_date": ["20261030", "20261030"],
                "weight": [1.5, 0.3],
            }
        )
        w_out = normalize("tushare", w_raw, dataset="index_weights")
        assert list(w_out["index_code"]) == ["000510.SH", "932000.CSI"]
        assert list(w_out["ticker"]) == ["000001.SZ", "920000.BJ"]
        SCHEMA["cn_stock_index_weights"].validate(w_out)

    def test_straightflush_index_basic_drops_ti_and_infers_meta(self):
        sf_raw = pd.DataFrame(
            {
                "thscode": ["000300.SH", "000510.CSI", "885909.TI", "932000.CSI"],
                "name": ["沪深300", "中证A500", "AI算力", "中证2000"],
                "list_date": ["2005-04-08", "2024-09-23", "2023-01-01", "2023-08-11"],
            }
        )
        out = normalize("straightflush", sf_raw, dataset="index_basic")
        assert list(out["ticker"]) == [
            "000300.SH",
            "000510.SH",
            "932000.CSI",
        ]
        sh_row = out[out["ticker"] == "000510.SH"].iloc[0]
        assert sh_row["category"] == "上证指数"
        assert sh_row["publisher"] == "上海证券交易所"
        SCHEMA["cn_stock_index_basic"].validate(out)


class TestAdaptersForIndexAndIndustry:
    def test_qdc_adapter_reads_industry_index_basic_and_weights(self, tmp_path: Path):
        qdc_root = tmp_path / "QDCData"
        (qdc_root / "cn_sw_index" / "index_member_history" / "full").mkdir(parents=True)
        (qdc_root / "cn_industry_tdx" / "full").mkdir(parents=True)
        (qdc_root / "cn_sw_index" / "index_info" / "full").mkdir(parents=True)
        (qdc_root / "cn_board" / "ths_index" / "full").mkdir(parents=True)
        (qdc_root / "cn_index_cons" / "full").mkdir(parents=True)

        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "l1_name": ["银行"],
                "l2_name": ["股份制银行"],
                "l3_name": ["股份制银行III"],
                "in_date": ["2021-12-13"],
                "is_new": ["Y"],
            }
        ).to_parquet(
            qdc_root / "cn_sw_index" / "index_member_history" / "full" / "all.parquet",
            index=False,
        )
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "l1_name": ["金融"],
                "l2_name": ["银行"],
                "l3_name": ["全国银行"],
                "snapshot_date": ["2026-10-30"],
            }
        ).to_parquet(qdc_root / "cn_industry_tdx" / "full" / "all.parquet", index=False)

        pd.DataFrame(
            {
                "index_code": ["801010.SI"],
                "index_name": ["农林牧渔"],
                "index_type": ["申万一级"],
            }
        ).to_parquet(
            qdc_root / "cn_sw_index" / "index_info" / "full" / "all.parquet",
            index=False,
        )
        pd.DataFrame(
            {
                "ts_code": ["885909.TI", "BAD.HK"],
                "name": ["AI", "HK"],
                "type": ["N", "I"],
                "exchange": ["A", "HK"],
            }
        ).to_parquet(
            qdc_root / "cn_board" / "ths_index" / "full" / "all.parquet", index=False
        )

        pd.DataFrame(
            {
                "index_code": ["000300", "000300"],
                "component_code": ["000001.XSHE", "000002.XSHE"],
                "trade_date": ["2026-10-30", "2026-09-30"],
                "weight": [1.5, 1.4],
            }
        ).to_parquet(qdc_root / "cn_index_cons" / "full" / "all.parquet", index=False)

        adapter = QdcAdapter(mode="cli", local_dir=qdc_root, auto_sync=False)
        ind_res = adapter.fetch("industry", TRADE_DAY)
        assert len(ind_res.df) == 2
        assert set(ind_res.df["_classification_src"]) == {"sw", "tdx"}

        ib_res = adapter.fetch("index_basic", TRADE_DAY)
        assert len(ib_res.df) == 1
        assert list(ib_res.df["_src_kind"]) == ["sw"]

        w_res = adapter.fetch("index_weights", TRADE_DAY)
        assert len(w_res.df) == 1
        assert w_res.df.iloc[0]["component_code"] == "000001.XSHE"

    def test_tushare_adapter_index_basic_pagination_and_weights_csi_fallback(self):
        fake_pro = MagicMock()

        def fake_index_basic(*, market: str, limit: int, offset: int):
            if market == "CSI" and offset == 0:
                return pd.DataFrame(
                    {
                        "ts_code": [f"93{i:04d}.CSI" for i in range(8000)],
                        "name": ["idx"] * 8000,
                        "category": ["规模"] * 8000,
                    }
                )
            if market == "CSI" and offset == 8000:
                return pd.DataFrame(
                    {"ts_code": ["939999.CSI"], "name": ["tail"], "category": ["规模"]}
                )
            if market == "SSE" and offset == 0:
                return pd.DataFrame(
                    {
                        "ts_code": ["000300.SH"],
                        "name": ["沪深300"],
                        "category": ["规模"],
                    }
                )
            return pd.DataFrame()

        def fake_index_weight(*, index_code: str, start_date: str, end_date: str):
            if index_code == "000510.SH":
                return pd.DataFrame()
            if index_code == "000510.CSI":
                return pd.DataFrame(
                    {
                        "index_code": ["000510.CSI"],
                        "con_code": ["000001.SZ"],
                        "trade_date": [start_date],
                        "weight": [0.9],
                    }
                )
            return pd.DataFrame()

        fake_pro.index_basic.side_effect = fake_index_basic
        fake_pro.index_member_all.return_value = pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "l1_name": ["银行"],
                "l2_name": ["银行"],
                "in_date": ["20200101"],
                "is_new": ["Y"],
            }
        )
        fake_pro.index_weight.side_effect = fake_index_weight

        adapter = TushareAdapter(token="dummy")
        with patch("tushare.pro_api", return_value=fake_pro):
            ib_res = adapter.fetch("index_basic", TRADE_DAY)
            ind_res = adapter.fetch("industry", TRADE_DAY)
            w_res = adapter.fetch("index_weights", TRADE_DAY)

        assert len(ib_res.df) == 8002
        assert len(ind_res.df) == 1
        assert list(w_res.df["index_code"]) == ["000510.CSI"]

    def test_straightflush_adapter_index_basic(self):
        adapter = StraightFlushAdapter(token="dummy")
        fake_resp = SimpleNamespace(
            status_code=200,
            json=lambda: {
                "code": 0,
                "data": {
                    "item": [
                        {
                            "thscode": "000300.SH",
                            "name": "沪深300",
                            "list_date": "2005-04-08",
                        },
                        {
                            "thscode": "885909.TI",
                            "name": "AI算力",
                            "list_date": "2023-01-01",
                        },
                    ]
                },
            },
        )
        with patch.object(adapter, "_ensure_session") as mock_sess:
            mock_sess.return_value.get.return_value = fake_resp
            res = adapter.fetch("index_basic", TRADE_DAY)
        assert len(res.df) == 2
        call_kwargs = mock_sess.return_value.get.call_args.kwargs
        assert call_kwargs["params"]["asset_type"] == "a-share-index"


class TestYearlyPartitionIngestionAndDqcRegression:
    def test_yearly_partition_helpers_and_multi_date_upsert(self, tmp_path: Path):
        assert is_yearly_partition("cn_stock_index_weights") is True
        assert is_multi_date_partition("cn_stock_index_weights") is True
        assert (
            partition_path(
                "cn_stock_index_weights", date(2026, 10, 30), data_root=tmp_path
            )
            == tmp_path / "asset" / "cn_stock_index_weights" / "2026.parquet"
        )

        class StubAdapter:
            def list_datasets(self):
                return ["index_weights"]

            def close(self):
                pass

            def fetch(self, dataset: str, d: date, watermark=None):
                df = pd.DataFrame(
                    {
                        "index_code": ["000300.SH"],
                        "component_code": [
                            "000001.XSHE" if d.month == 9 else "600519.XSHG"
                        ],
                        "trade_date": [d.strftime("%Y-%m-%d")],
                        "weight": [1.5 if d.month == 9 else 2.5],
                    }
                )
                return SimpleNamespace(df=df, watermark=d.strftime("%Y%m%d"))

        with patch("data.adapters.get_adapter", return_value=StubAdapter()):
            ingest_table(
                "cn_stock_index_weights",
                date(2026, 9, 30),
                source="qdc",
                data_root=tmp_path,
                cross_check=False,
            )
            ingest_table(
                "cn_stock_index_weights",
                date(2026, 10, 30),
                source="qdc",
                data_root=tmp_path,
                cross_check=False,
            )

        out_path = tmp_path / "asset" / "cn_stock_index_weights" / "2026.parquet"
        written = pd.read_parquet(out_path)
        assert len(written) == 2
        assert _already_ingested(
            "cn_stock_index_weights", date(2026, 9, 30), "qdc", tmp_path
        )
        assert _already_ingested(
            "cn_stock_index_weights", date(2026, 10, 30), "qdc", tmp_path
        )
        assert not _already_ingested(
            "cn_stock_index_weights", date(2026, 8, 31), "qdc", tmp_path
        )

    def test_cross_source_check_index_weights_uses_three_key_join(self):
        df_a = pd.DataFrame(
            {
                "index_code": ["000300.SH", "932000.CSI"],
                "ticker": ["000001.SZ", "920000.BJ"],
                "trade_date": [TRADE_DAY, TRADE_DAY],
                "weight": [1.0, 0.5],
            }
        )
        df_b = df_a.copy()
        df_b.loc[1, "weight"] = 0.6  # +20% weight mismatch
        res = cross_source_check(
            df_a,
            df_b,
            "cn_stock_index_weights",
            TRADE_DAY,
            secondary_source="tushare",
        )
        assert res.matched_rows == 2
        assert set(res.mismatched_fields) == {"weight"}
        assert res.mismatched_fields["weight"].mismatch_rate == pytest.approx(0.5)

    def test_build_reference_overrides_prefers_stock_basic_and_prev_stats(
        self, tmp_path: Path
    ):
        (tmp_path / "asset" / "cn_stock_industry").mkdir(parents=True)
        pd.DataFrame(
            {
                "ticker": ["000001.SZ"],
                "industry_l1": ["银行"],
                "industry_l2": ["股份制银行"],
                "industry_l3": [None],
                "classification": ["sw"],
                "effective_date": [date(2024, 1, 1)],
            }
        ).to_parquet(
            tmp_path / "asset" / "cn_stock_industry" / "industry.parquet", index=False
        )
        (tmp_path / "asset" / "cn_stock_basic").mkdir(parents=True)
        pd.DataFrame(
            {"ticker": ["000001.SZ", "600519.SH"], "list_status": ["L", "L"]}
        ).to_parquet(
            tmp_path / "asset" / "cn_stock_basic" / "stock_basic.parquet", index=False
        )

        ov_stock = build_reference_overrides(
            tmp_path, "cn_stock_bars_daily", date(2026, 10, 30)
        )
        assert set(ov_stock["universe"]) == {"000001.SZ", "600519.SH"}

        (tmp_path / "asset" / "cn_stock_index_basic").mkdir(parents=True)
        pd.DataFrame(
            {
                "ticker": ["000300.SH", "939999.CSI"],
                "name": ["沪深300", "冷门指数"],
                "category": ["规模", "规模"],
            }
        ).to_parquet(
            tmp_path / "asset" / "cn_stock_index_basic" / "index_basic.parquet",
            index=False,
        )
        (tmp_path / "asset" / "cn_stock_index_bars_daily").mkdir(parents=True)
        pd.DataFrame(
            {
                "ticker": ["000300.SH"],
                "trade_date": [date(2026, 10, 29)],
                "close": [3900.0],
            }
        ).to_parquet(
            tmp_path / "asset" / "cn_stock_index_bars_daily" / "2026-10.parquet",
            index=False,
        )

        ov_idx = build_reference_overrides(
            tmp_path, "cn_stock_index_bars_daily", date(2026, 10, 30)
        )
        assert ov_idx["universe"] == ["000300.SH"]

    def test_cross_source_check_industry_uses_ticker_classification_join(self):
        df_a = pd.DataFrame(
            {
                "ticker": ["000001.SZ", "000001.SZ"],
                "industry_l1": ["银行", "金融"],
                "industry_l2": ["股份制银行", "银行"],
                "industry_l3": [None, None],
                "classification": ["sw", "tdx"],
                "effective_date": [date(2021, 12, 13), date(2026, 11, 3)],
            }
        )
        df_b = df_a.iloc[[0]].copy()
        res = cross_source_check(
            df_a,
            df_b,
            "cn_stock_industry",
            TRADE_DAY,
            secondary_source="tushare",
        )
        assert res.matched_rows == 1
        assert res.missing_in_secondary == 1
        assert res.missing_in_primary == 0
