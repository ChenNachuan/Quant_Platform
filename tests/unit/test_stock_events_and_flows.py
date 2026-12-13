"""Batch A 股东资本事件与竞价/涨跌停/筹码表（7 张）单元测试。"""

from __future__ import annotations

import pandas as pd

from data.ingestion import cross_source_check
from data.normalizers.amazingdata_normalizer import normalize as ad_normalize
from data.normalizers.qdc_normalizer import normalize as qdc_normalize
from data.normalizers.straightflush_normalizer import normalize as sf_normalize
from data.storage_schema import SCHEMA


def test_events_restricted_repurchase_holder_pledge() -> None:
    qdc_rr = pd.DataFrame(
        {
            "ts_code": ["688001.SH"],
            "ann_date": ["2026-11-10"],
            "float_date": ["2026-11-20"],
            "holder_name": ["某创投"],
            "float_share": [1_000_000.0],
            "float_ratio": [0.02],
            "share_type": ["首发原股东限售股份"],
        }
    )
    ad_rr = pd.DataFrame(
        {
            "MARKET_CODE": ["688001.SH"],
            "ANN_DATE": ["20261110"],
            "LIST_DATE": ["20261120"],
            "HOLDER_NAME": ["某创投"],
            "SHARE_LST": [1_000_000.0],
            "SHARE_RATIO": [0.02],
            "SHARE_LST_TYPE_NAME": ["首发原股东限售股份"],
            "SHARE_LST_IS_ANN": [1],
        }
    )
    out_qdc = SCHEMA["cn_stock_restricted_release"].validate(
        qdc_normalize("restricted_release", qdc_rr)
    )
    out_ad = SCHEMA["cn_stock_restricted_release"].validate(
        ad_normalize("restricted_release", ad_rr)
    )
    cc = cross_source_check(
        out_qdc, out_ad, "cn_stock_restricted_release", secondary_source="amazingdata"
    )
    assert cc.mismatch_rate == 0.0

    qdc_rep = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "ann_date": ["2026-11-15"],
            "proc": ["实施"],
            "vol": [500_000.0],
            "amount": [6_000_000.0],
        }
    )
    out_rep = SCHEMA["cn_stock_repurchase"].validate(
        qdc_normalize("repurchase", qdc_rep)
    )
    assert out_rep["proc"].iloc[0] == "实施"

    qdc_ht = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "ann_date": ["2026-11-15"],
            "holder_name": ["张三"],
            "in_de": ["IN"],
            "change_vol": [10_000.0],
        }
    )
    out_ht = SCHEMA["cn_stock_holder_trade"].validate(
        qdc_normalize("holder_trade", qdc_ht)
    )
    assert out_ht["in_de"].iloc[0] == "IN"

    ad_pl = pd.DataFrame(
        {
            "MARKET_CODE": ["000001.SZ"],
            "ANN_DATE": ["20261115"],
            "HOLDER_NAME": ["某控股"],
            "TOTAL_PLEDGE_SHR": [2_000_000.0],
            "BEGIN_DATE": ["20261114"],
            "IS_DISFROZEN": [0],
        }
    )
    out_pl = SCHEMA["cn_stock_pledge"].validate(ad_normalize("pledge", ad_pl))
    assert out_pl["is_release"].iloc[0] == False  # noqa: E712


def test_auction_limit_pool_chips_perf() -> None:
    sf_auc = pd.DataFrame(
        {
            "thscode": ["600519.SH"],
            "trade_date": ["2026-11-20"],
            "auction_price": [1550.0],
            "auction_volume": [12000],
            "auction_amount": [18_600_000.0],
        }
    )
    qdc_auc = pd.DataFrame(
        {
            "symbol": ["600519.XSHG"],
            "trade_date": ["2026-11-20"],
            "auction_price": [1550.0],
            "auction_volume": [12000.0],
            "auction_amount": [18_600_000.0],
        }
    )
    out_sf = SCHEMA["cn_stock_auction"].validate(sf_normalize("auction", sf_auc))
    out_qdc = SCHEMA["cn_stock_auction"].validate(qdc_normalize("auction", qdc_auc))
    cc = cross_source_check(out_sf, out_qdc, "cn_stock_auction", secondary_source="qdc")
    assert cc.mismatch_rate == 0.0

    qdc_lp = pd.DataFrame(
        {
            "symbol": ["000001.XSHE"],
            "trade_date": ["2026-11-20"],
            "limit_up_time": ["09:35:00"],
            "open_times": [1.0],
            "limit_up_streak": ["2"],
            "sector": ["银行"],
        }
    )
    out_lp = SCHEMA["cn_stock_limit_pool"].validate(qdc_normalize("limit_pool", qdc_lp))
    assert out_lp["pool_type"].iloc[0] == "up"

    qdc_cp = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": ["2026-11-20"],
            "his_low": [8.5],
            "his_high": [15.2],
            "cost_50pct": [11.3],
            "winner_rate": [68.5],
        }
    )
    out_cp = SCHEMA["cn_stock_chips_perf"].validate(qdc_normalize("chips_perf", qdc_cp))
    assert out_cp["winner_rate"].iloc[0] == 68.5
