"""Tushare 标准化器（仅格式转换与单位换算）。

边界处理：
* 日线行情（``stock`` / ``etf`` / ``index``）：``vol``（手->股 ×100）、``amount``（千元->元 ×1000），停牌 ``suspend_d`` 映射为布尔值；``etf`` 过滤场内 ETF 代码段；``index`` 将不冲突的 ``000xxx.CSI`` 规范为 ``000xxx.SH`` 并过滤合法指数代码。
* 交易日历（``calendar``）：提取 ``cal_date`` / ``trade_date`` 输出标准 ``cn_calendar`` 结构。
* 基础档案（``stock_basic``）：``SSE/SZSE/BSE -> SH/SZ/BJ``，剔除 ``Txxxxxx`` 与 B 股，缺失 ``market`` 按前缀补全。
* 指数基础档案（``index_basic``）：不冲突的 ``000xxx.CSI -> .SH``，非正 ``base_point <= 0`` 置 ``NaN``。
* 行业分类（``industry``）：保留 ``is_new == 'Y'``，``l1_name/l2_name/l3_name`` 映射为申万 ``classification='sw'``。
* 指数成分权重（``index_weights``）：指数代码对齐 ``.SH/.SZ/.CSI/.BJ``，成分股按 ``validate_stock_ticker`` 过滤。
* 日频估值（``fundamental``）：``total_mv``/``circ_mv``（万元->元 ×10000）、``total_share``/``float_share``（万股->股 ×10000），``pe -> pe_lyr``。
* 风控状态（``daily_status``）：非正参考价/涨跌停价置 ``NaN``，按收盘价与最高/最低价计算封板/触及标志。
* 公司行动（``corporate_actions``）：``div_proc == '实施'``，``ann_date`` 缺失回退 ``imp_ann_date``，送转按 ``stk_bo_rate + stk_co_rate``（缺失回退 ``stk_div``）拆分并合并同日同类型记录。
"""

from __future__ import annotations

import re
from typing import Any

import numpy as np
import pandas as pd

from core.asset_rules import (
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
    _normalize_calendar_frame,
    _safe_date_series,
)

__all__ = ["normalize"]

_SUPPORTED_DATASETS = frozenset(
    {
        "stock",
        "etf",
        "index",
        "index_basic",
        "industry",
        "index_weights",
        "calendar",
        "stock_basic",
        "fundamental",
        "daily_status",
        "corporate_actions",
    }
)

_SSE_CSI_INDEX_RE = re.compile(r"^(000\d{3})\.CSI$")

# 同时存在 suspend_d 与 suspend 时，以 suspend_d 为主并先合并避免重命名冲突
_SUSPEND_COALESCE_PRIMARY = "suspend_d"

_EXCHANGE_TO_CODE: dict[str, str] = {
    "SSE": "SH",
    "SZSE": "SZ",
    "BSE": "BJ",
    "SH": "SH",
    "SZ": "SZ",
    "BJ": "BJ",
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

_FUNDAMENTAL_COLUMNS: list[str] = [
    "ticker",
    "trade_date",
    "total_market_cap",
    "float_market_cap",
    "pe_ttm",
    "pe_lyr",
    "pb",
    "ps_ttm",
    "total_shares",
    "float_shares",
    "quality_flag",
]

_DAILY_STATUS_COLUMNS: list[str] = [
    "ticker",
    "trade_date",
    "pre_close",
    "up_limit",
    "down_limit",
    "limit_pct",
    "is_st",
    "is_suspend",
    "is_limit_up",
    "is_limit_down",
    "touched_limit_up",
    "touched_limit_down",
    "is_xr",
    "quality_flag",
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

_INDUSTRY_COLUMNS: list[str] = [
    "ticker",
    "industry_l1",
    "industry_l2",
    "industry_l3",
    "classification",
    "effective_date",
]

_INDEX_WEIGHTS_COLUMNS: list[str] = [
    "index_code",
    "ticker",
    "trade_date",
    "weight",
    "in_date",
    "out_date",
]


def _clean_nullable_str(series: pd.Series) -> pd.Series:
    def _clean_one(v: Any) -> str | None:
        if v is None or (isinstance(v, float) and pd.isna(v)):
            return None
        s = str(v).strip()
        if not s or s.lower() in {"none", "nan", "<na>", "nat"}:
            return None
        return s

    return series.map(_clean_one)


def _map_sse_csi_index(series: pd.Series) -> pd.Series:
    cleaned = series.where(series.notna(), "").astype(str).str.strip()
    existing = set(cleaned)
    return cleaned.map(
        lambda t: (
            f"{m.group(1)}.SH"
            if (m := _SSE_CSI_INDEX_RE.match(t)) and f"{m.group(1)}.SH" not in existing
            else t
        )
    )


def _normalize_stock_basic(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return pd.DataFrame(columns=_STOCK_BASIC_COLUMNS)

    df = raw_df.copy()
    if "ts_code" in df.columns and "ticker" not in df.columns:
        df = df.rename(columns={"ts_code": "ticker"})

    df["ticker"] = df["ticker"].astype(str).str.strip()
    df = df[df["ticker"].map(validate_stock_ticker)].copy()
    if df.empty:
        return pd.DataFrame(columns=_STOCK_BASIC_COLUMNS)

    if "exchange" in df.columns:
        mapped_ex = df["exchange"].astype(str).str.strip().map(_EXCHANGE_TO_CODE)
        fallback_ex = df["ticker"].str.split(".").str[-1]
        df["exchange"] = mapped_ex.fillna(fallback_ex)
    else:
        df["exchange"] = df["ticker"].str.split(".").str[-1]

    inferred_mkt = df["ticker"].map(_infer_stock_market)
    if "market" in df.columns:
        raw_mkt = df["market"].where(df["market"].notna(), "").astype(str).str.strip()
        df["market"] = raw_mkt.where(raw_mkt != "", inferred_mkt)
    else:
        df["market"] = inferred_mkt

    if "list_status" in df.columns:
        df["list_status"] = (
            df["list_status"].fillna("L").astype(str).str.strip().replace("", "L")
        )
    else:
        df["list_status"] = "L"

    df["list_date"] = _safe_date_series(df["list_date"])
    df = df[df["list_date"].notna()].copy()

    if "delist_date" in df.columns:
        df["delist_date"] = _safe_date_series(df["delist_date"])
    elif "end_date" in df.columns:
        df["delist_date"] = _safe_date_series(df["end_date"])
    else:
        df["delist_date"] = None

    if "is_hs" in df.columns:
        df["is_hs"] = df["is_hs"].where(df["is_hs"].notna(), None)
        df["is_hs"] = df["is_hs"].map(
            lambda v: str(v).strip() if v is not None and str(v).strip() else None
        )
    else:
        df["is_hs"] = None

    if "old_code" not in df.columns:
        df["old_code"] = None

    df["name"] = df["name"].fillna("").astype(str).str.strip()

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
    if "ts_code" in df.columns and "ticker" not in df.columns:
        df = df.rename(columns={"ts_code": "ticker"})
    elif "index_code" in df.columns and "ticker" not in df.columns:
        df = df.rename(columns={"index_code": "ticker"})

    if "ticker" not in df.columns:
        out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
        out["base_point"] = pd.Series(dtype="float64")
        return out

    tickers = _map_sse_csi_index(df["ticker"])
    names = _clean_nullable_str(
        df["name"] if "name" in df.columns else pd.Series(None, index=df.index)
    )
    cats = _clean_nullable_str(
        df["category"] if "category" in df.columns else pd.Series(None, index=df.index)
    )
    if "market" in df.columns:
        mkt_fallback = _clean_nullable_str(df["market"])
        cats = cats.where(cats.notna(), mkt_fallback)
    cats = cats.fillna("指数")

    pubs = (
        _clean_nullable_str(df["publisher"])
        if "publisher" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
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


def _normalize_industry(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    df = raw_df.copy()
    if "is_new" in df.columns:
        df = df[df["is_new"].astype(str) == "Y"].copy()
    if df.empty:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    for alt in ("ts_code", "con_code", "ticker"):
        if alt in df.columns:
            if alt != "ticker":
                df = df.rename(columns={alt: "ticker"})
            break

    if "ticker" not in df.columns:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    tickers = df["ticker"].where(df["ticker"].notna(), "").astype(str).str.strip()
    l1 = _clean_nullable_str(
        df["l1_name"]
        if "l1_name" in df.columns
        else df.get("industry_l1", pd.Series(None, index=df.index))
    )
    l2 = _clean_nullable_str(
        df["l2_name"]
        if "l2_name" in df.columns
        else df.get("industry_l2", pd.Series(None, index=df.index))
    )
    l3 = _clean_nullable_str(
        df["l3_name"]
        if "l3_name" in df.columns
        else df.get("industry_l3", pd.Series(None, index=df.index))
    )
    eff_col = (
        "in_date"
        if "in_date" in df.columns
        else ("effective_date" if "effective_date" in df.columns else None)
    )
    eff_dates = (
        _safe_date_series(df[eff_col])
        if eff_col is not None
        else pd.Series(None, index=df.index, dtype="object")
    )
    cls_series = (
        _clean_nullable_str(df["classification"]).str.lower()
        if "classification" in df.columns
        else pd.Series("sw", index=df.index, dtype="object")
    )

    valid = (
        tickers.map(validate_equity_ticker).fillna(False)
        & l1.notna()
        & l2.notna()
        & cls_series.notna()
        & eff_dates.notna()
    )
    if not valid.any():
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    out = pd.DataFrame(
        {
            "ticker": tickers.loc[valid].values,
            "industry_l1": l1.loc[valid].values,
            "industry_l2": l2.loc[valid].values,
            "industry_l3": l3.loc[valid].values,
            "classification": cls_series.loc[valid].values,
            "effective_date": eff_dates.loc[valid].values,
        }
    )
    return (
        out.reindex(columns=_INDUSTRY_COLUMNS)
        .drop_duplicates(subset=["ticker", "classification"], keep="last")
        .sort_values(["ticker", "classification"], kind="mergesort")
        .reset_index(drop=True)
    )


def _normalize_index_weights(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        out = pd.DataFrame(columns=_INDEX_WEIGHTS_COLUMNS)
        out["weight"] = pd.Series(dtype="float64")
        return out

    df = raw_df.copy()
    if "index_code" not in df.columns:
        out = pd.DataFrame(columns=_INDEX_WEIGHTS_COLUMNS)
        out["weight"] = pd.Series(dtype="float64")
        return out

    comp_col = next(
        (c for c in ("con_code", "ticker", "ts_code") if c in df.columns), None
    )
    if comp_col is None or "trade_date" not in df.columns:
        out = pd.DataFrame(columns=_INDEX_WEIGHTS_COLUMNS)
        out["weight"] = pd.Series(dtype="float64")
        return out

    index_codes = _map_sse_csi_index(df["index_code"])
    tickers = df[comp_col].where(df[comp_col].notna(), "").astype(str).str.strip()
    trade_dates = _safe_date_series(df["trade_date"])

    valid = (
        index_codes.map(validate_index_ticker).fillna(False)
        & ~index_codes.astype(str).str.endswith(".TI")
        & tickers.map(validate_stock_ticker).fillna(False)
        & trade_dates.notna()
    )
    if not valid.any():
        out = pd.DataFrame(columns=_INDEX_WEIGHTS_COLUMNS)
        out["weight"] = pd.Series(dtype="float64")
        return out

    weight_ser = (
        pd.to_numeric(df.loc[valid, "weight"], errors="coerce").astype("float64")
        if "weight" in df.columns
        else pd.Series(np.nan, index=df.index[valid], dtype="float64")
    )
    weight_ser = weight_ser.where(weight_ser >= 0, np.nan)

    in_dates = (
        _safe_date_series(df.loc[valid, "in_date"])
        if "in_date" in df.columns
        else pd.Series(None, index=df.index[valid], dtype="object")
    )
    out_dates = (
        _safe_date_series(df.loc[valid, "out_date"])
        if "out_date" in df.columns
        else pd.Series(None, index=df.index[valid], dtype="object")
    )

    out = pd.DataFrame(
        {
            "index_code": index_codes.loc[valid].values,
            "ticker": tickers.loc[valid].values,
            "trade_date": trade_dates.loc[valid].values,
            "weight": weight_ser.values,
            "in_date": in_dates.values,
            "out_date": out_dates.values,
        }
    )
    return (
        out.reindex(columns=_INDEX_WEIGHTS_COLUMNS)
        .drop_duplicates(subset=["index_code", "ticker", "trade_date"], keep="last")
        .sort_values(["trade_date", "index_code", "ticker"], kind="mergesort")
        .reset_index(drop=True)
    )


def _normalize_fundamental(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        out = pd.DataFrame(columns=_FUNDAMENTAL_COLUMNS)
        out["total_shares"] = pd.Series(dtype="int64")
        out["float_shares"] = pd.Series(dtype="int64")
        out["quality_flag"] = pd.Series(dtype="int64")
        return out

    df = raw_df.copy()
    if "ts_code" in df.columns and "ticker" not in df.columns:
        df = df.rename(columns={"ts_code": "ticker"})
    if "pe" in df.columns and "pe_lyr" not in df.columns:
        df = df.rename(columns={"pe": "pe_lyr"})

    df["ticker"] = df["ticker"].astype(str).str.strip()
    df = df[df["ticker"].map(validate_equity_ticker)].copy()
    df["trade_date"] = _safe_date_series(df["trade_date"])

    # Tushare total_mv/circ_mv 为万元（*10000 -> 元）；total_share/float_share 为万股（*10000 -> 股）
    df["total_market_cap"] = (
        pd.to_numeric(df.get("total_mv"), errors="coerce").astype("float64") * 10000.0
    )
    df["float_market_cap"] = (
        pd.to_numeric(df.get("circ_mv"), errors="coerce").astype("float64") * 10000.0
    )
    total_shares_f = (
        pd.to_numeric(df.get("total_share"), errors="coerce").astype("float64")
        * 10000.0
    )
    float_shares_f = (
        pd.to_numeric(df.get("float_share"), errors="coerce").astype("float64")
        * 10000.0
    )

    for col in ("pe_ttm", "pe_lyr", "pb", "ps_ttm"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        else:
            df[col] = np.nan

    valid_mask = (
        df["trade_date"].notna()
        & (df["total_market_cap"] > 0)
        & (df["float_market_cap"] > 0)
        & (total_shares_f > 0)
        & (float_shares_f > 0)
    )
    df = df.loc[valid_mask].copy()
    df["total_shares"] = total_shares_f.loc[valid_mask].round().astype("int64")
    df["float_shares"] = float_shares_f.loc[valid_mask].round().astype("int64")
    df["quality_flag"] = 0

    return (
        df.reindex(columns=_FUNDAMENTAL_COLUMNS)
        .drop_duplicates(subset=["ticker", "trade_date"])
        .sort_values(["ticker", "trade_date"])
        .reset_index(drop=True)
    )


def _normalize_daily_status(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        out = pd.DataFrame(columns=_DAILY_STATUS_COLUMNS)
        for bc in (
            "is_st",
            "is_suspend",
            "is_limit_up",
            "is_limit_down",
            "touched_limit_up",
            "touched_limit_down",
            "is_xr",
        ):
            out[bc] = pd.Series(dtype="bool")
        out["quality_flag"] = pd.Series(dtype="int64")
        return out

    df = raw_df.copy()
    if "ts_code" in df.columns and "ticker" not in df.columns:
        df = df.rename(columns={"ts_code": "ticker"})
    df["ticker"] = df["ticker"].astype(str).str.strip()
    df = df[df["ticker"].map(validate_stock_ticker)].copy()
    df["trade_date"] = _safe_date_series(df["trade_date"])
    df = df[df["trade_date"].notna()].copy()

    for price_col in ("pre_close", "up_limit", "down_limit"):
        if price_col in df.columns:
            ser = pd.to_numeric(df[price_col], errors="coerce").astype("float64")
            df[price_col] = ser.where(ser > 0, np.nan)
        else:
            df[price_col] = np.nan

    # 清洗无涨跌幅限制日占位哨兵值（tushare.stk_limit 返回 up_limit>=9999 配对 down_limit<=0.01）
    unlim_sentinel = df["up_limit"] >= 9999.0
    if unlim_sentinel.any():
        df.loc[unlim_sentinel, "up_limit"] = np.nan
        paired_down = unlim_sentinel & (df["down_limit"] <= 0.01)
        df.loc[paired_down, "down_limit"] = np.nan

    valid_ratio = (df["pre_close"] > 0) & df["up_limit"].notna()
    limit_pct = pd.Series(np.nan, index=df.index, dtype="float64")
    limit_pct.loc[valid_ratio] = (
        (df.loc[valid_ratio, "up_limit"] / df.loc[valid_ratio, "pre_close"] - 1.0)
        .round(4)
        .clip(lower=0.0)
    )
    df["limit_pct"] = limit_pct

    df["is_st"] = (
        df["is_st"].fillna(False).astype(bool) if "is_st" in df.columns else False
    )
    df["is_suspend"] = (
        df["is_suspend"].fillna(False).astype(bool)
        if "is_suspend" in df.columns
        else False
    )
    df["is_xr"] = (
        df["is_xr"].fillna(False).astype(bool) if "is_xr" in df.columns else False
    )

    close = pd.to_numeric(df.get("close"), errors="coerce")
    high = pd.to_numeric(df.get("high"), errors="coerce")
    low = pd.to_numeric(df.get("low"), errors="coerce")
    df["is_limit_up"] = (
        (close.notna() & df["up_limit"].notna() & (close >= df["up_limit"] - 1e-6))
        if "close" in df.columns
        else False
    )
    df["is_limit_down"] = (
        (close.notna() & df["down_limit"].notna() & (close <= df["down_limit"] + 1e-6))
        if "close" in df.columns
        else False
    )
    df["touched_limit_up"] = (
        (high.notna() & df["up_limit"].notna() & (high >= df["up_limit"] - 1e-6))
        if "high" in df.columns
        else False
    )
    df["touched_limit_down"] = (
        (low.notna() & df["down_limit"].notna() & (low <= df["down_limit"] + 1e-6))
        if "low" in df.columns
        else False
    )
    df["quality_flag"] = 0

    return (
        df.reindex(columns=_DAILY_STATUS_COLUMNS)
        .drop_duplicates(subset=["ticker", "trade_date"])
        .sort_values(["ticker", "trade_date"])
        .reset_index(drop=True)
    )


def _normalize_corporate_actions(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    df = raw_df.copy()
    if "div_proc" in df.columns:
        df = df[df["div_proc"].astype(str) == "实施"].copy()
    if df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    if "ts_code" in df.columns and "ticker" not in df.columns:
        df = df.rename(columns={"ts_code": "ticker"})
    df["ticker"] = df["ticker"].astype(str).str.strip()
    df = df[df["ticker"].map(validate_equity_ticker)].copy()
    df["ex_date"] = _safe_date_series(df["ex_date"])
    df = df[df["ex_date"].notna()].copy()
    if df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    ann = (
        _safe_date_series(df["ann_date"])
        if "ann_date" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
    if "imp_ann_date" in df.columns:
        imp_ann = _safe_date_series(df["imp_ann_date"])
        ann = ann.where(ann.notna(), imp_ann)
    rec = (
        _safe_date_series(df["record_date"])
        if "record_date" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )

    cash = (
        pd.to_numeric(df["cash_div_tax"], errors="coerce").fillna(0.0)
        if "cash_div_tax" in df.columns
        else pd.Series(0.0, index=df.index)
    )
    bo = (
        pd.to_numeric(df["stk_bo_rate"], errors="coerce").fillna(0.0)
        if "stk_bo_rate" in df.columns
        else pd.Series(0.0, index=df.index)
    )
    co = (
        pd.to_numeric(df["stk_co_rate"], errors="coerce").fillna(0.0)
        if "stk_co_rate" in df.columns
        else pd.Series(0.0, index=df.index)
    )
    stock_div = bo + co
    if "stk_div" in df.columns:
        stk_total = pd.to_numeric(df["stk_div"], errors="coerce").fillna(0.0)
        stock_div = stock_div.where(stock_div > 0, stk_total)

    def _dedup_event_rows(sub_df: pd.DataFrame, val_col: str) -> pd.DataFrame:
        # Tushare pro.dividend 在跨期查询中常对同一次分红/送转返回多条重复“实施”行
        # （仅 end_date 不同或缺失 ann_date）；在聚合求和前按同日同金额去重并优先保留日期完整行。
        work = sub_df.copy()
        work["_val_key"] = pd.to_numeric(work[val_col], errors="coerce").round(4)
        work["_has_dates"] = work["announce_date"].notna().astype(int) + work[
            "record_date"
        ].notna().astype(int)
        return (
            work.sort_values("_has_dates", kind="mergesort")
            .drop_duplicates(subset=["ticker", "ex_date", "_val_key"], keep="last")
            .drop(columns=["_val_key", "_has_dates"])
        )

    parts: list[pd.DataFrame] = []
    cash_mask = cash > 0
    if cash_mask.any():
        div_df = pd.DataFrame(
            {
                "ticker": df.loc[cash_mask, "ticker"].values,
                "ex_date": df.loc[cash_mask, "ex_date"].values,
                "event_type": "dividend",
                "announce_date": ann.loc[cash_mask].values,
                "record_date": rec.loc[cash_mask].values,
                "detail": [f"每股派{v:.6g}元" for v in cash.loc[cash_mask]],
                "cash_dividend": cash.loc[cash_mask].values,
                "stock_dividend": np.nan,
                "rights_price": np.nan,
                "rights_ratio": np.nan,
            }
        )
        parts.append(_dedup_event_rows(div_df, "cash_dividend"))

    stock_mask = stock_div > 0
    if stock_mask.any():
        bon_df = pd.DataFrame(
            {
                "ticker": df.loc[stock_mask, "ticker"].values,
                "ex_date": df.loc[stock_mask, "ex_date"].values,
                "event_type": "bonus",
                "announce_date": ann.loc[stock_mask].values,
                "record_date": rec.loc[stock_mask].values,
                "detail": [f"每股送转{v:.6g}股" for v in stock_div.loc[stock_mask]],
                "cash_dividend": np.nan,
                "stock_dividend": stock_div.loc[stock_mask].values,
                "rights_price": np.nan,
                "rights_ratio": np.nan,
            }
        )
        parts.append(_dedup_event_rows(bon_df, "stock_dividend"))

    if not parts:
        return _finalize_corporate_actions(pd.DataFrame())
    return _finalize_corporate_actions(pd.concat(parts, ignore_index=True))


def normalize(dataset: str, raw_df: pd.DataFrame) -> pd.DataFrame:
    """将 Tushare 原始 DataFrame 转换为平台规范表格式并完成单位换算。"""
    if dataset not in _SUPPORTED_DATASETS:
        raise ValueError(f"unsupported dataset: {dataset!r}")

    if dataset == "calendar":
        return _normalize_calendar_frame(raw_df, ("cal_date", "trade_date"))
    if dataset == "stock_basic":
        return _normalize_stock_basic(raw_df)
    if dataset == "index_basic":
        return _normalize_index_basic(raw_df)
    if dataset == "industry":
        return _normalize_industry(raw_df)
    if dataset == "index_weights":
        return _normalize_index_weights(raw_df)
    if dataset == "fundamental":
        return _normalize_fundamental(raw_df)
    if dataset == "daily_status":
        return _normalize_daily_status(raw_df)
    if dataset == "corporate_actions":
        return _normalize_corporate_actions(raw_df)

    df = raw_df.copy()
    if _SUSPEND_COALESCE_PRIMARY in df.columns and "suspend" in df.columns:
        sd = df["suspend_d"]
        if sd.dtype == object or sd.dtype.name == "string":
            coerced = sd.map({"S": True, " ": False}).astype("boolean")
        else:
            coerced = sd.astype("boolean")
        fallback = df["suspend"]
        if fallback.dtype == object or fallback.dtype.name == "string":
            fallback = fallback.map({"S": True, " ": False}).astype("boolean")
        else:
            fallback = fallback.astype("boolean")
        df["suspend_d"] = coerced.fillna(fallback).fillna(False).astype("boolean")
        df = df.drop(columns=["suspend"])

    df = df.rename(columns=SOURCE_COLUMN_MAP["tushare"])

    if "ticker" in df.columns:
        df["ticker"] = df["ticker"].astype(str).str.strip()
        if dataset == "etf":
            df = df[df["ticker"].map(validate_etf_ticker)].copy()
        elif dataset == "index":
            existing_tickers = set(df["ticker"])
            df["ticker"] = df["ticker"].map(
                lambda t: (
                    f"{m.group(1)}.SH"
                    if (m := _SSE_CSI_INDEX_RE.match(t))
                    and f"{m.group(1)}.SH" not in existing_tickers
                    else t
                )
            )
            df = df[
                df["ticker"].map(validate_index_ticker)
                & ~df["ticker"].astype(str).str.endswith(".TI")
            ].copy()

    if "trade_date" in df.columns:
        df["trade_date"] = _safe_date_series(df["trade_date"])

    # 单位换算：vol（手->股 ×100）、amount（千元->元 ×1000）
    if "volume" in df.columns:
        df["volume"] = pd.to_numeric(df["volume"], errors="coerce") * 100
    if "amount" in df.columns:
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce") * 1000.0

    # 停牌标记：suspend_d 协议为 'S' 停牌 / ' ' 正常交易
    if "suspend" in df.columns and (
        df["suspend"].dtype == object or df["suspend"].dtype.name == "string"
    ):
        df["suspend"] = df["suspend"].map({"S": True, " ": False})

    return _coerce_and_finalize_bars(df)
