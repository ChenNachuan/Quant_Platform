"""Batch A 独立 ETF 域扩展表（3 张）单元测试。"""

from __future__ import annotations

import pandas as pd

from data.normalizers.amazingdata_normalizer import normalize as ad_normalize
from data.normalizers.qdc_normalizer import normalize as qdc_normalize
from data.normalizers.straightflush_normalizer import normalize as sf_normalize
from data.storage_schema import SCHEMA


def test_etf_fundamental_minute_tick_normalize() -> None:
    qdc_ef = pd.DataFrame(
        {
            "code": ["510300"],
            "exchange": ["SSE"],
            "date": ["2026-11-20"],
            "shares": [5_000_000_000.0],
            "close": [4.1],
        }
    )
    out_qdc = SCHEMA["cn_etf_fundamental"].validate(
        qdc_normalize("etf_fundamental", qdc_ef)
    )
    assert out_qdc["ticker"].iloc[0] == "510300.SH"
    assert abs(out_qdc["total_nav"].iloc[0] - 20_500_000_000.0) < 1e-3

    sf_ef = pd.DataFrame(
        {
            "thscode": ["510300.SH"],
            "nav_date": ["2026-11-20"],
            "unit_nav": [4.102],
            "adj_nav": [5.21],
        }
    )
    out_sf = SCHEMA["cn_etf_fundamental"].validate(
        sf_normalize("etf_fundamental", sf_ef)
    )
    assert out_sf["unit_nav"].iloc[0] == 4.102

    qdc_min = pd.DataFrame(
        {
            "ts": [1763602200000],  # 2025-11-20 09:30:00 +08:00
            "symbol": ["510300.XSHG"],
            "open": [4.1],
            "high": [4.12],
            "low": [4.09],
            "close": [4.11],
            "volume": [100_000.0],
            "amount": [411_000.0],
        }
    )
    out_min = SCHEMA["cn_etf_bars_minute"].validate(
        qdc_normalize("etf_minute", qdc_min)
    )
    assert out_min["ticker"].iloc[0] == "510300.SH"

    qdc_tk = pd.DataFrame(
        {
            "code": ["510300.XSHG"],
            "trade_date": ["2026-11-20"],
            "seq": [1],
            "t": ["09:30:00"],
            "price": [4.11],
            "volume": [1000],
            "bs": [1],
        }
    )
    out_tk = SCHEMA["cn_etf_tick"].validate(qdc_normalize("etf_tick", qdc_tk))
    assert out_tk["bs_flag"].iloc[0] == "B"

    ad_tk = pd.DataFrame(
        {
            "MARKET_CODE": ["510300.SH"],
            "TRADE_TIME": ["2026-11-20 09:30:00"],
            "SEQ": [1],
            "PRICE": [4.11],
            "VOLUME": [1000],
            "AMOUNT": [4110.0],
            "BS_FLAG": ["B"],
        }
    )
    out_ad_tk = SCHEMA["cn_etf_tick"].validate(ad_normalize("etf_tick", ad_tk))
    assert out_ad_tk["amount"].iloc[0] == 4110.0
