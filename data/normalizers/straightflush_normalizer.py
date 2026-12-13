"""同花顺（扶摇 / StraightFlush）标准化器（仅格式转换）。

映射规则：
* ``thscode`` -> ``ticker``（裸代码按前缀补全交易所后缀）。
* 指数过滤：``dataset in {"index", "index_basic"}`` 时均直接抛弃同花顺自编指数（``*.TI``），
  仅保留交易所/指数公司权威指数；``index_basic`` 按后缀推断 ``category``/``publisher``。
* 指数后缀对齐：对 ``000xxx.CSI``（上交所同步发布的中证指数，如 ``000510.CSI``、``000860.CSI``）
  在不与既有 ``.SH`` 代码冲突的前提下统一映射为 ``.SH``，对齐 QDC 与 AmazingData。
* ``date_ms``（``Asia/Shanghai`` 毫秒时间戳）-> ``trade_date``（``datetime.date``）。
* ``volume`` 原生单位即为股，转为可空 ``Int64``。
* 字段辨析：扶摇 ``PriceBarItem.turnover`` 实际为成交额（元），应映射为 ``amount``；
  快照字段 ``turnover_ratio_pct`` 才是换手率，映射为 ``turnover``。
* 基础档案（``stock_basic``）：从 ``thscode`` / ``exchange`` / ``list_date`` / ``end_date`` 构造规范 9 列。
* 公司行动（``corporate_actions``）：将 ``ex_date_ms`` 转为北京日期，
  按 ``dividend`` / ``bonus`` / ``rights`` 拆分为强类型事件行（忽略非正负值异常），并合并同日同类型事件。
"""

from __future__ import annotations

import re
from typing import Any

import numpy as np
import pandas as pd

from core.asset_rules import (
    PREFIX_EXCHANGE,
    validate_equity_ticker,
    validate_etf_ticker,
    validate_index_ticker,
    validate_stock_ticker,
)
from data.normalizers import (
    SOURCE_COLUMN_MAP,
    _coerce_and_finalize_bars,
    _finalize_corporate_actions,
    _infer_stock_market,
    _ms_to_shanghai_date,
    _qualify_prefix_ticker,
    _safe_date_series,
)

__all__ = ["normalize"]

_SUPPORTED_DATASETS = frozenset(
    {
        "stock",
        "stock_basic",
        "index_basic",
        "corporate_actions",
        "fundamental_income",
        "fundamental_balance",
        "fundamental_cashflow",
        "fundamental_indicator",
        "auction",
        "limit_pool",
        "etf",
        "etf_fundamental",
        "index",
        "calendar",
    }
)

_SSE_CSI_INDEX_RE = re.compile(r"^(000\d{3})\.CSI$")

_EXCHANGE_MAP: dict[str, str] = {
    "SH": "SH",
    "SZ": "SZ",
    "BJ": "BJ",
    "SSE": "SH",
    "SZSE": "SZ",
    "BSE": "BJ",
    "SHG": "SH",
    "SHE": "SZ",
}

_STOCK_BASIC_COLUMNS: list[str] = [
    "ticker",
    "name",
    "exchange",
    "market",
    "list_status",
    "list_date",
    "delist_date",
    "is_hs",
    "old_code",
]

_INDEX_BASIC_COLUMNS: list[str] = [
    "ticker",
    "name",
    "category",
    "publisher",
    "base_date",
    "base_point",
    "list_date",
]

_SUFFIX_INDEX_META: dict[str, tuple[str, str | None]] = {
    "CSI": ("中证指数", "中证指数有限公司"),
    "SH": ("上证指数", "上海证券交易所"),
    "SZ": ("深证指数", "深圳证券交易所"),
    "BJ": ("北证指数", "北京证券交易所"),
    "CNI": ("国证指数", "深圳证券信息有限公司"),
    "SI": ("申万指数", "申万宏源研究所"),
    "CI": ("中信指数", "中信证券"),
}


def _clean_nullable_str(series: pd.Series) -> pd.Series:
    def _clean_one(v: Any) -> str | None:
        if v is None or (isinstance(v, float) and pd.isna(v)):
            return None
        s = str(v).strip()
        if not s or s.lower() in {"none", "nan", "<na>", "nat"}:
            return None
        return s

    return series.map(_clean_one)


def _safe_sf_index_ticker(val: Any) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    s = str(val).strip()
    if not s:
        return ""
    if "." in s:
        return s
    ex = PREFIX_EXCHANGE.get(s[:2])
    return f"{s}.{ex}" if ex else s


def _normalize_calendar(raw_df: pd.DataFrame) -> pd.DataFrame:
    """将同花顺交易日历原始表转为 ``cn_calendar`` 规范结构（单列 ``trade_date``）。"""
    if raw_df.empty:
        return pd.DataFrame({"trade_date": pd.Series(dtype="object")})
    df = raw_df.copy()
    if "trade_date" in df.columns:
        dates = pd.to_datetime(df["trade_date"], errors="coerce").dt.date
    elif "date" in df.columns:
        dates = pd.to_datetime(
            df["date"].astype(str), format="mixed", errors="coerce"
        ).dt.date
    elif "date_ms" in df.columns:
        dates = _ms_to_shanghai_date(df["date_ms"])
    else:
        raise ValueError("calendar raw_df missing 'trade_date', 'date', or 'date_ms'")
    out = pd.DataFrame({"trade_date": dates}).dropna(subset=["trade_date"])
    return (
        out.drop_duplicates(subset=["trade_date"])
        .sort_values("trade_date")
        .reset_index(drop=True)
    )


def _normalize_stock_basic(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return pd.DataFrame(columns=_STOCK_BASIC_COLUMNS)

    df = raw_df.copy()
    if "thscode" in df.columns:
        df["ticker"] = df["thscode"].astype(str).map(_qualify_prefix_ticker)
    elif "ticker" in df.columns:
        df["ticker"] = df["ticker"].astype(str).map(_qualify_prefix_ticker)
    else:
        raise ValueError("straightflush stock_basic raw_df missing 'thscode'/'ticker'")

    df = df[df["ticker"].map(validate_stock_ticker)].copy()
    if df.empty:
        return pd.DataFrame(columns=_STOCK_BASIC_COLUMNS)

    fallback_ex = df["ticker"].str.split(".").str[-1]
    if "exchange" in df.columns:
        mapped_ex = (
            df["exchange"].astype(str).str.strip().str.upper().map(_EXCHANGE_MAP)
        )
        df["exchange"] = mapped_ex.fillna(fallback_ex)
    else:
        df["exchange"] = fallback_ex

    df["market"] = df["ticker"].map(_infer_stock_market)
    df["name"] = (
        df.get("name", pd.Series("", index=df.index)).fillna("").astype(str).str.strip()
    )
    df["list_date"] = _safe_date_series(df["list_date"])
    df = df[df["list_date"].notna()].copy()

    if "end_date" in df.columns:
        df["delist_date"] = _safe_date_series(df["end_date"])
    elif "delist_date" in df.columns:
        df["delist_date"] = _safe_date_series(df["delist_date"])
    else:
        df["delist_date"] = None

    df["list_status"] = np.where(df["delist_date"].notna(), "D", "L")
    df["is_hs"] = None
    df["old_code"] = None

    return (
        df.reindex(columns=_STOCK_BASIC_COLUMNS)
        .drop_duplicates(subset=["ticker"])
        .sort_values("ticker")
        .reset_index(drop=True)
    )


def _normalize_index_basic(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
        out["base_point"] = pd.Series(dtype="float64")
        return out

    df = raw_df.copy()
    if "thscode" in df.columns:
        raw_codes = df["thscode"].map(_safe_sf_index_ticker)
    elif "ticker" in df.columns:
        raw_codes = df["ticker"].map(_safe_sf_index_ticker)
    else:
        raise ValueError("straightflush index_basic raw_df missing 'thscode'/'ticker'")

    existing = set(raw_codes)
    tickers = raw_codes.map(
        lambda t: (
            f"{m.group(1)}.SH"
            if (m := _SSE_CSI_INDEX_RE.match(t)) and f"{m.group(1)}.SH" not in existing
            else t
        )
    )

    names = _clean_nullable_str(
        df["name"] if "name" in df.columns else pd.Series(None, index=df.index)
    )
    suffixes = tickers.map(lambda t: t.rsplit(".", 1)[-1] if "." in t else "")
    inferred_cats = suffixes.map(
        lambda s: _SUFFIX_INDEX_META.get(s, ("其他指数", None))[0]
    )
    inferred_pubs = suffixes.map(
        lambda s: _SUFFIX_INDEX_META.get(s, ("其他指数", None))[1]
    )

    if "category" in df.columns:
        raw_cats = _clean_nullable_str(df["category"])
        cats = raw_cats.where(raw_cats.notna(), inferred_cats)
    else:
        cats = inferred_cats

    if "publisher" in df.columns:
        raw_pubs = _clean_nullable_str(df["publisher"])
        pubs = raw_pubs.where(raw_pubs.notna(), inferred_pubs)
    else:
        pubs = inferred_pubs

    base_dates = (
        _safe_date_series(df["base_date"])
        if "base_date" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
    base_points = (
        pd.to_numeric(df["base_point"], errors="coerce").astype("float64")
        if "base_point" in df.columns
        else pd.Series(np.nan, index=df.index, dtype="float64")
    )
    base_points = base_points.where(base_points > 0, np.nan)
    list_dates = (
        _safe_date_series(df["list_date"])
        if "list_date" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )

    valid = (
        tickers.map(validate_index_ticker).fillna(False)
        & ~tickers.astype(str).str.endswith(".TI")
        & names.notna()
        & cats.notna()
    )
    if not valid.any():
        out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
        out["base_point"] = pd.Series(dtype="float64")
        return out

    out = pd.DataFrame(
        {
            "ticker": tickers.loc[valid].values,
            "name": names.loc[valid].values,
            "category": cats.loc[valid].values,
            "publisher": pubs.loc[valid].values,
            "base_date": base_dates.loc[valid].values,
            "base_point": base_points.loc[valid].values,
            "list_date": list_dates.loc[valid].values,
        }
    )
    return (
        out.reindex(columns=_INDEX_BASIC_COLUMNS)
        .drop_duplicates(subset=["ticker"], keep="first")
        .sort_values("ticker", kind="mergesort")
        .reset_index(drop=True)
    )


def _normalize_corporate_actions(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    df = raw_df.copy()
    if "thscode" in df.columns:
        df["ticker"] = df["thscode"].astype(str).map(_qualify_prefix_ticker)
    elif "ticker" in df.columns:
        df["ticker"] = df["ticker"].astype(str).map(_qualify_prefix_ticker)
    else:
        raise ValueError("straightflush corporate_actions missing 'thscode'/'ticker'")

    df = df[df["ticker"].map(validate_equity_ticker)].copy()
    if df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    if "ex_date_ms" in df.columns:
        df["ex_date"] = _ms_to_shanghai_date(df["ex_date_ms"])
    elif "ex_date" in df.columns:
        df["ex_date"] = _safe_date_series(df["ex_date"])
    else:
        raise ValueError(
            "straightflush corporate_actions missing 'ex_date_ms'/'ex_date'"
        )

    df = df[df["ex_date"].notna()].copy()
    if df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    div_ps = pd.to_numeric(df.get("dividend_per_share"), errors="coerce").fillna(0.0)
    bon_ps = pd.to_numeric(df.get("per_share_bonus"), errors="coerce").fillna(0.0)
    allot_ratio = pd.to_numeric(df.get("allotment_ratio"), errors="coerce").fillna(0.0)
    allot_price = pd.to_numeric(df.get("allotment_price"), errors="coerce").fillna(0.0)

    parts: list[pd.DataFrame] = []

    div_mask = div_ps > 0
    if div_mask.any():
        parts.append(
            pd.DataFrame(
                {
                    "ticker": df.loc[div_mask, "ticker"].values,
                    "ex_date": df.loc[div_mask, "ex_date"].values,
                    "event_type": "dividend",
                    "announce_date": None,
                    "record_date": None,
                    "detail": [f"10派{v * 10:.6g}元" for v in div_ps.loc[div_mask]],
                    "cash_dividend": div_ps.loc[div_mask].values,
                    "stock_dividend": np.nan,
                    "rights_price": np.nan,
                    "rights_ratio": np.nan,
                }
            )
        )

    # 忽略已知个别负值异常（per_share_bonus < 0）
    bon_mask = bon_ps > 0
    if bon_mask.any():
        parts.append(
            pd.DataFrame(
                {
                    "ticker": df.loc[bon_mask, "ticker"].values,
                    "ex_date": df.loc[bon_mask, "ex_date"].values,
                    "event_type": "bonus",
                    "announce_date": None,
                    "record_date": None,
                    "detail": [f"10送转{v * 10:.6g}股" for v in bon_ps.loc[bon_mask]],
                    "cash_dividend": np.nan,
                    "stock_dividend": bon_ps.loc[bon_mask].values,
                    "rights_price": np.nan,
                    "rights_ratio": np.nan,
                }
            )
        )

    rights_mask = allot_ratio > 0
    if rights_mask.any():
        r_prices = allot_price.loc[rights_mask].where(
            allot_price.loc[rights_mask] > 0, np.nan
        )
        parts.append(
            pd.DataFrame(
                {
                    "ticker": df.loc[rights_mask, "ticker"].values,
                    "ex_date": df.loc[rights_mask, "ex_date"].values,
                    "event_type": "rights",
                    "announce_date": None,
                    "record_date": None,
                    "detail": [
                        f"10配{r * 10:.6g}股"
                        + (f"(配股价{p:.4g}元)" if pd.notna(p) else "")
                        for r, p in zip(allot_ratio.loc[rights_mask], r_prices)
                    ],
                    "cash_dividend": np.nan,
                    "stock_dividend": np.nan,
                    "rights_price": r_prices.values,
                    "rights_ratio": allot_ratio.loc[rights_mask].values,
                }
            )
        )

    if not parts:
        return _finalize_corporate_actions(pd.DataFrame())
    return _finalize_corporate_actions(pd.concat(parts, ignore_index=True))


def _sf_float(df: pd.DataFrame, candidates: tuple[str, ...]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            return pd.to_numeric(df[col], errors="coerce").astype("float64")
    return pd.Series(np.nan, index=df.index, dtype="float64")


def _sf_str(
    df: pd.DataFrame, candidates: tuple[str, ...], default: str | None = None
) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            s = _clean_nullable_str(df[col])
            return s.fillna(default) if default is not None else s
    if default is not None:
        return pd.Series(default, index=df.index, dtype="object")
    return pd.Series(None, index=df.index, dtype="object")


def _sf_date(df: pd.DataFrame, candidates: tuple[str, ...]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            if col.endswith("_ms"):
                return _ms_to_shanghai_date(df[col])
            return _safe_date_series(df[col])
    return pd.Series(pd.NaT, index=df.index, dtype="object")


def _sf_stock_tickers(raw_df: pd.DataFrame) -> tuple[pd.Series, pd.Series]:
    col = next(
        (c for c in ("thscode", "ticker", "symbol") if c in raw_df.columns), None
    )
    if col is None:
        return pd.Series([], dtype="object"), pd.Series([], dtype="bool")
    tickers = raw_df[col].astype(str).map(_qualify_prefix_ticker)
    return tickers, tickers.map(validate_stock_ticker).fillna(False)


def _normalize_sf_statement(
    raw_df: pd.DataFrame,
    columns: list[str],
    field_map: dict[str, tuple[str, ...]],
) -> pd.DataFrame:
    if raw_df.empty:
        return pd.DataFrame(columns=columns)
    tickers, mask = _sf_stock_tickers(raw_df)
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=columns)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["report_date"] = _sf_date(df, ("period_end_ms", "report_date"))
    out["ann_date"] = _sf_date(df, ("report_date_ms", "ann_date"))
    out["f_ann_date"] = pd.Series(pd.NaT, index=df.index, dtype="object")
    out["statement_type"] = _sf_str(
        df, ("fiscal_period", "period", "statement_type"), default="1"
    )
    out["comp_type"] = _sf_str(df, ("comp_type",))
    for k, cands in field_map.items():
        out[k] = _sf_float(df, cands)
    out = out[out["report_date"].notna() & out["ann_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=columns)
    pk = ["ticker", "report_date", "ann_date", "statement_type"]
    return (
        out.sort_values(pk, kind="mergesort")
        .drop_duplicates(subset=pk, keep="last")[columns]
        .reset_index(drop=True)
    )


def _normalize_sf_indicator(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "report_date",
        "ann_date",
        "roe",
        "roe_waa",
        "roe_dt",
        "roa",
        "roic",
        "grossprofit_margin",
        "netprofit_margin",
        "debt_to_assets",
        "current_ratio",
        "quick_ratio",
        "assets_turn",
        "netprofit_yoy",
        "or_yoy",
        "audit_result",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _sf_stock_tickers(raw_df)
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["report_date"] = _sf_date(df, ("report_date", "period_end_ms"))
    out["ann_date"] = _sf_date(df, ("ann_date", "report_date_ms"))
    out["roe"] = _sf_float(df, ("index_weighted_avg_roe", "roe"))
    out["roe_waa"] = _sf_float(df, ("index_weighted_avg_roe", "roe_waa"))
    out["roe_dt"] = _sf_float(df, ("index_deduct_weighted_avg_roe", "roe_dt"))
    out["roa"] = _sf_float(df, ("total_assets_net_ratio", "roa"))
    out["roic"] = _sf_float(df, ("roic",))
    out["grossprofit_margin"] = _sf_float(
        df, ("sale_gross_margin", "grossprofit_margin")
    )
    out["netprofit_margin"] = _sf_float(
        df, ("sale_net_interest_ratio", "netprofit_margin")
    )
    out["debt_to_assets"] = _sf_float(df, ("assets_debt_ratio", "debt_to_assets"))
    out["current_ratio"] = _sf_float(df, ("current_ratio",))
    out["quick_ratio"] = _sf_float(df, ("quick_ratio",))
    out["assets_turn"] = _sf_float(df, ("total_assets_turnover_ratio", "assets_turn"))
    out["netprofit_yoy"] = _sf_float(
        df, ("net_profit_yoy_growth_ratio", "netprofit_yoy")
    )
    out["or_yoy"] = _sf_float(df, ("operating_income_yoy_growth_ratio", "or_yoy"))
    out["audit_result"] = _sf_str(df, ("audit_result",))
    out = out[out["report_date"].notna() & out["ann_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "report_date", "ann_date"]
    return (
        out.sort_values(pk, kind="mergesort")
        .drop_duplicates(subset=pk, keep="last")[cols]
        .reset_index(drop=True)
    )


def _normalize_sf_auction(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "trade_date",
        "auction_session",
        "price",
        "pre_close",
        "pct_chg",
        "volume",
        "amount",
        "turnover_rate",
        "volume_ratio",
        "quality_flag",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _sf_stock_tickers(raw_df)
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _sf_date(df, ("trade_date", "date_ms", "date"))
    out["auction_session"] = _sf_str(df, ("auction_session",), default="open")
    out["price"] = _sf_float(df, ("auction_price", "price"))
    out["pre_close"] = _sf_float(df, ("pre_close_price", "pre_close"))
    out["pct_chg"] = _sf_float(df, ("auction_pct", "pct_chg"))
    out["volume"] = (
        _sf_float(df, ("auction_volume", "volume"))
        .fillna(0.0)
        .clip(lower=0.0)
        .round()
        .astype("int64")
    )
    out["amount"] = (
        _sf_float(df, ("auction_amount", "amount")).fillna(0.0).clip(lower=0.0)
    )
    out["turnover_rate"] = _sf_float(
        df, ("auction_turnover_pct", "turnover_rate")
    ).clip(lower=0.0)
    out["volume_ratio"] = _sf_float(df, ("auction_volume_ratio", "volume_ratio")).clip(
        lower=0.0
    )
    out["quality_flag"] = np.int64(0)
    out = out[
        out["trade_date"].notna() & out["price"].notna() & (out["price"] > 0)
    ].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date", "auction_session"]
    return (
        out.sort_values(pk, kind="mergesort")
        .drop_duplicates(subset=pk, keep="last")[cols]
        .reset_index(drop=True)
    )


def _normalize_sf_limit_pool(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "trade_date",
        "pool_type",
        "first_time",
        "last_time",
        "open_times",
        "streak_days",
        "seal_amount",
        "theme",
        "quality_flag",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _sf_stock_tickers(raw_df)
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _sf_date(df, ("trade_date", "date_ms", "date"))
    out["pool_type"] = _sf_str(df, ("pool_type",), default="up")
    out["first_time"] = _sf_str(
        df, ("limit_up_time", "first_limit_time", "first_seal_time")
    )
    out["last_time"] = _sf_str(df, ("last_limit_time", "last_seal_time"))
    out["open_times"] = _sf_float(df, ("open_times",)).clip(lower=0.0)
    out["streak_days"] = _sf_float(df, ("continue_day_cnt", "streak_days")).clip(
        lower=0.0
    )
    out["seal_amount"] = _sf_float(df, ("seal_money", "max_seal_money")).clip(lower=0.0)
    out["theme"] = _sf_str(df, ("limit_up_reason", "theme"))
    out["quality_flag"] = np.int64(0)
    out = out[out["trade_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date", "pool_type"]
    return (
        out.sort_values(pk, kind="mergesort")
        .drop_duplicates(subset=pk, keep="last")[cols]
        .reset_index(drop=True)
    )


def _normalize_sf_etf_fundamental(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "trade_date",
        "unit_nav",
        "accum_nav",
        "nav_adj_factor",
        "iopv",
        "total_shares",
        "total_nav",
        "quality_flag",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    col = next(
        (c for c in ("thscode", "ticker", "symbol") if c in raw_df.columns), None
    )
    if col is None:
        return pd.DataFrame(columns=cols)
    tickers = raw_df[col].astype(str).map(_qualify_prefix_ticker)
    mask = tickers.map(validate_etf_ticker).fillna(False)
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _sf_date(df, ("nav_date", "trade_date", "date"))
    out["unit_nav"] = _sf_float(df, ("unit_nav",))
    out["accum_nav"] = _sf_float(df, ("accum_nav",))
    out["nav_adj_factor"] = _sf_float(df, ("adj_nav", "nav_adj_factor"))
    out["iopv"] = _sf_float(df, ("iopv",))
    out["total_shares"] = _sf_float(df, ("total_shares",)).clip(lower=0.0)
    out["total_nav"] = _sf_float(df, ("total_nav",)).clip(lower=0.0)
    out["quality_flag"] = np.int64(0)
    out = out[out["trade_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date"]
    return (
        out.sort_values(pk, kind="mergesort")
        .drop_duplicates(subset=pk, keep="last")[cols]
        .reset_index(drop=True)
    )


def normalize(dataset: str, raw_df: pd.DataFrame) -> pd.DataFrame:
    """将扶摇原始列名与 ``date_ms`` 转换为平台规范表格式。"""
    if dataset not in _SUPPORTED_DATASETS:
        raise ValueError(f"unsupported dataset: {dataset!r}")
    if dataset == "calendar":
        return _normalize_calendar(raw_df)
    if dataset == "stock_basic":
        return _normalize_stock_basic(raw_df)
    if dataset == "index_basic":
        return _normalize_index_basic(raw_df)
    if dataset == "corporate_actions":
        return _normalize_corporate_actions(raw_df)
    if dataset == "fundamental_income":
        return _normalize_sf_statement(
            raw_df,
            [
                "ticker",
                "report_date",
                "ann_date",
                "f_ann_date",
                "statement_type",
                "comp_type",
                "basic_eps",
                "diluted_eps",
                "total_revenue",
                "revenue",
                "total_cogs",
                "operate_profit",
                "total_profit",
                "net_profit",
                "net_profit_attr_p",
                "net_profit_dedt",
                "rd_exp",
                "ebit",
                "ebitda",
            ],
            {
                "basic_eps": ("basic_eps",),
                "diluted_eps": ("diluted_eps",),
                "total_revenue": ("operating_income", "total_revenue"),
                "revenue": ("operating_income", "revenue"),
                "total_cogs": ("operating_costs", "total_cogs"),
                "operate_profit": ("operating_profit", "operate_profit"),
                "total_profit": ("profit_total", "total_profit"),
                "net_profit": ("net_profit",),
                "net_profit_attr_p": ("parent_holder_net_profit", "net_profit_attr_p"),
                "net_profit_dedt": ("net_profit_dedt",),
                "rd_exp": ("research_and_development_expenses", "rd_exp"),
                "ebit": ("ebit",),
                "ebitda": ("ebitda",),
            },
        )
    if dataset == "fundamental_balance":
        return _normalize_sf_statement(
            raw_df,
            [
                "ticker",
                "report_date",
                "ann_date",
                "f_ann_date",
                "statement_type",
                "comp_type",
                "total_assets",
                "total_cur_assets",
                "total_nca",
                "money_cap",
                "accounts_receiv",
                "inventories",
                "total_liab",
                "total_cur_liab",
                "total_ncl",
                "total_hldr_eqy_exc_min_int",
                "total_hldr_eqy_inc_min_int",
                "total_share",
            ],
            {
                "total_assets": ("assets_total", "total_assets"),
                "total_cur_assets": ("total_current_assets", "total_cur_assets"),
                "total_nca": ("non_current_nets_total", "total_nca"),
                "money_cap": ("cash", "money_cap"),
                "accounts_receiv": ("accounts_receivable", "accounts_receiv"),
                "inventories": ("inventories",),
                "total_liab": ("total_debt", "total_liab"),
                "total_cur_liab": ("total_cur_liab",),
                "total_ncl": ("total_ncl",),
                "total_hldr_eqy_exc_min_int": (
                    "holder_equity_total",
                    "total_hldr_eqy_exc_min_int",
                ),
                "total_hldr_eqy_inc_min_int": (
                    "holder_equity_total",
                    "total_hldr_eqy_inc_min_int",
                ),
                "total_share": ("total_share",),
            },
        )
    if dataset == "fundamental_cashflow":
        return _normalize_sf_statement(
            raw_df,
            [
                "ticker",
                "report_date",
                "ann_date",
                "f_ann_date",
                "statement_type",
                "comp_type",
                "n_cashflow_act",
                "n_cashflow_inv_act",
                "n_cash_flows_fnc_act",
                "c_fr_sale_sg",
                "c_paid_to_for_empl",
                "c_pay_acq_const_fiolta",
                "free_cashflow",
                "n_incr_cash_cash_equ",
            ],
            {
                "n_cashflow_act": ("act_cash_flow_net", "n_cashflow_act"),
                "n_cashflow_inv_act": ("invest_cash_flow_net", "n_cashflow_inv_act"),
                "n_cash_flows_fnc_act": (
                    "financing_cash_flow_net",
                    "n_cash_flows_fnc_act",
                ),
                "c_fr_sale_sg": ("c_fr_sale_sg",),
                "c_paid_to_for_empl": ("c_paid_to_for_empl",),
                "c_pay_acq_const_fiolta": (
                    "pay_fixed_assets_etc_cash",
                    "c_pay_acq_const_fiolta",
                ),
                "free_cashflow": ("free_cashflow",),
                "n_incr_cash_cash_equ": (
                    "cash_equivalents_net_addition",
                    "n_incr_cash_cash_equ",
                ),
            },
        )
    if dataset == "fundamental_indicator":
        return _normalize_sf_indicator(raw_df)
    if dataset == "auction":
        return _normalize_sf_auction(raw_df)
    if dataset == "limit_pool":
        return _normalize_sf_limit_pool(raw_df)
    if dataset == "etf_fundamental":
        return _normalize_sf_etf_fundamental(raw_df)

    df = raw_df.copy()

    if "date_ms" in df.columns:
        df["trade_date"] = _ms_to_shanghai_date(df["date_ms"])
        df = df.drop(columns=["date_ms"])
    elif "date" in df.columns and "trade_date" not in df.columns:
        df = df.rename(columns={"date": "trade_date"})

    # 若输入同时含 amount 与扶摇 turnover，合并后移除 turnover 以免重命名冲突
    if "amount" in df.columns and "turnover" in df.columns:
        df["amount"] = df["amount"].fillna(df["turnover"])
        df = df.drop(columns=["turnover"])

    df = df.rename(columns=SOURCE_COLUMN_MAP["straightflush"])

    if "ticker" in df.columns and len(df) > 0:
        df["ticker"] = df["ticker"].astype(str).map(_qualify_prefix_ticker)
        if dataset == "index":
            # 抛弃同花顺自编 .TI 指数
            df = df.loc[~df["ticker"].str.endswith(".TI")].copy()
            existing_tickers = set(df["ticker"])
            df["ticker"] = df["ticker"].map(
                lambda t: (
                    f"{m.group(1)}.SH"
                    if (m := _SSE_CSI_INDEX_RE.match(t))
                    and f"{m.group(1)}.SH" not in existing_tickers
                    else t
                )
            )

    if "trade_date" in df.columns and len(df) > 0:
        non_null = df["trade_date"].dropna()
        if len(non_null) > 0 and isinstance(non_null.iloc[0], str):
            df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date

    return _coerce_and_finalize_bars(df)
