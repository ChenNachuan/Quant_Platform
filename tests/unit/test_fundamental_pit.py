"""Batch A PIT 财务与一致预期表（6 张）单元测试。"""

from __future__ import annotations

from datetime import date

import pandas as pd

from data.ingestion import cross_source_check
from data.normalizers.amazingdata_normalizer import normalize as ad_normalize
from data.normalizers.qdc_normalizer import normalize as qdc_normalize
from data.normalizers.straightflush_normalizer import normalize as sf_normalize
from data.storage_schema import SCHEMA


def test_pit_income_balance_cashflow_normalize_and_cross_check() -> None:
    qdc_inc = pd.DataFrame(
        {
            "symbol": ["600519.XSHG"],
            "report_date": ["2025-12-31"],
            "notice_date": ["2026-04-15"],
            "REPORT_TYPE": ["1"],
            "ORG_TYPE": ["1"],
            "BASIC_EPS": [68.5],
            "TOTAL_OPERATE_INCOME": [1.7e11],
            "OPERATE_INCOME": [1.7e11],
            "NETPROFIT": [8.6e10],
        }
    )
    sf_inc = pd.DataFrame(
        {
            "thscode": ["600519.SH"],
            "period_end_ms": [1767110400000],  # 2025-12-31
            "report_date_ms": [1776182400000],  # 2026-04-15
            "fiscal_period": ["1"],
            "basic_eps": [68.5],
            "operating_income": [1.7e11],
            "net_profit": [8.6e10],
        }
    )
    ad_inc = pd.DataFrame(
        {
            "MARKET_CODE": ["600519.SH"],
            "REPORTING_PERIOD": ["20251231"],
            "ANN_DATE": ["20260415"],
            "STATEMENT_TYPE": ["1"],
            "BASIC_EPS": [68.5],
            "TOT_OPERA_REV": [1.7e11],
            "NET_PRO_EXCL_MIN_INT_INC": [8.6e10],
        }
    )
    out_qdc = SCHEMA["cn_stock_fundamental_income"].validate(
        qdc_normalize("fundamental_income", qdc_inc)
    )
    out_sf = SCHEMA["cn_stock_fundamental_income"].validate(
        sf_normalize("fundamental_income", sf_inc)
    )
    out_ad = SCHEMA["cn_stock_fundamental_income"].validate(
        ad_normalize("fundamental_income", ad_inc)
    )
    assert len(out_qdc) == 1
    assert out_qdc["ticker"].iloc[0] == "600519.SH"
    assert out_qdc["report_date"].iloc[0] == date(2025, 12, 31)
    assert out_sf["ann_date"].iloc[0] == date(2026, 4, 15)
    assert out_ad["basic_eps"].iloc[0] == 68.5

    cc = cross_source_check(
        out_sf, out_qdc, "cn_stock_fundamental_income", secondary_source="qdc"
    )
    assert cc.mismatch_rate == 0.0

    qdc_bal = pd.DataFrame(
        {
            "symbol": ["000001.XSHE"],
            "report_date": ["2025-12-31"],
            "notice_date": ["2026-03-20"],
            "REPORT_TYPE": ["1"],
            "TOTAL_ASSETS": [5.7e12],
            "TOTAL_LIABILITIES": [5.2e12],
            "TOTAL_EQUITY": [5.0e11],
        }
    )
    out_bal = SCHEMA["cn_stock_fundamental_balance"].validate(
        qdc_normalize("fundamental_balance", qdc_bal)
    )
    assert out_bal["ticker"].iloc[0] == "000001.SZ"

    qdc_cf = pd.DataFrame(
        {
            "symbol": ["000001.XSHE"],
            "report_date": ["2025-12-31"],
            "notice_date": ["2026-03-20"],
            "REPORT_TYPE": ["1"],
            "NETCASH_OPERATE": [1.2e11],
            "NETCASH_INVEST": [-3.0e10],
            "NETCASH_FINANCE": [-2.0e10],
        }
    )
    out_cf = SCHEMA["cn_stock_fundamental_cashflow"].validate(
        qdc_normalize("fundamental_cashflow", qdc_cf)
    )
    assert out_cf["n_cashflow_act"].iloc[0] == 1.2e11


def test_indicator_segment_consensus_normalize() -> None:
    qdc_ind = pd.DataFrame(
        {
            "SECUCODE": ["600519.SH"],
            "REPORT_DATE": ["2025-12-31"],
            "NOTICE_DATE": ["2026-04-15"],
            "ROEJQ": [32.5],
            "ROIC": [28.0],
        }
    )
    out_ind = SCHEMA["cn_stock_fundamental_indicator"].validate(
        qdc_normalize("fundamental_indicator", qdc_ind)
    )
    assert out_ind["roe"].iloc[0] == 32.5

    qdc_seg = pd.DataFrame(
        {
            "symbol": ["600519.XSHG"],
            "report_date": ["2025-12-31"],
            "category_type": ["产品"],
            "main_business_composition": ["茅台酒"],
            "operating_revenue": [1.4e11],
            "gross_margin": [0.94],
        }
    )
    out_seg = SCHEMA["cn_stock_fundamental_segment"].validate(
        qdc_normalize("fundamental_segment", qdc_seg)
    )
    assert out_seg["segment_name"].iloc[0] == "茅台酒"

    qdc_con = pd.DataFrame(
        {
            "symbol": ["600519.XSHG"],
            "trade_date": ["2026-11-20"],
            "eps_fy1": [72.0],
            "eps_fy1_n": [35.0],
            "rating_score": [4.8],
        }
    )
    out_con = SCHEMA["cn_stock_fundamental_consensus"].validate(
        qdc_normalize("fundamental_consensus", qdc_con)
    )
    assert out_con["eps_fy1"].iloc[0] == 72.0
