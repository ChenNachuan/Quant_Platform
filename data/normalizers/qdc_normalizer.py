"""QDCData 标准化器（仅格式转换与类型规范）。

映射规则：
* 代码后缀：``.XSHG -> .SH``、``.XSHE -> .SZ``、``.XBSE -> .BJ``，裸代码按前缀补全。
  其中 ``cn_dividend``（``corporate_actions``）、``daily_status``、``stock``、``industry`` 与
  ``index_weights`` 的北交所错缀修复为 ``.BJ``。
* 个股日线（``stock``）：按 ``validate_stock_ticker`` 剔除 B 股（``200xxx``/``900xxx`` 等）。
* 时间转换：``ts``（Unix 毫秒）按 ``Asia/Shanghai`` 时区转无时区 ``datetime`` / ``trade_date``。
* 复权因子：按 ``hfq_factor -> adj_factor -> adjfactor`` 优先级保留原值，缺失默认 ``1.0``，不因停牌覆写。
* 基本面（``fundamental``）：``pe_latest_yr`` 优先映射为 ``pe_lyr``（回退 ``pe_static``），
  ``pb_excl_other_equity_mrq`` 优先映射为 ``pb``（回退 ``pb``）；剔除 B 股与停牌/无股本空行。
* 公司行动（``corporate_actions``）：``cn_dividend`` 仅保留 ``实施分配``，原始每 10 股数值除以 10 转每股，
  并按 ``dividend`` / ``bonus``（送股 + 转增）拆分为独立强类型事件行；同日同标的若同时存在 ``.XBSE`` 与
  ``92xxxx.XSHE`` 镜像重复行则剔除 ``.XSHE`` 镜像以避免双倍加总。
* 行业分类（``industry``）：融合申万（``sw``，``cn_sw_index``）与通达信（``tdx``，``cn_industry_tdx``），
  按 ``validate_equity_ticker`` 剔除未规范/B 股及缺失一二级行业行。
* 指数成分权重（``index_weights``）：按前缀规范指数代码（``000->.SH``、``399->.SZ``、``899->.BJ``、``93/92->.CSI``），
  剔除非法成分代码与非 A 股标的。
* 指数基础档案（``index_basic``）：标准化申万（``.SI``）指数目录，并直接丢弃同花顺自编 ``.TI`` 指数。
"""

from __future__ import annotations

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
    _coerce_and_finalize_minute_bars,
    _finalize_corporate_actions,
    _ms_to_shanghai_date,
    _ms_to_shanghai_datetime,
    _qualify_prefix_ticker,
    _safe_date_series,
)

__all__ = ["normalize"]

_SUPPORTED_DATASETS = frozenset(
    {
        "stock",
        "stock_minute",
        "fundamental",
        "fundamental_income",
        "fundamental_balance",
        "fundamental_cashflow",
        "fundamental_indicator",
        "fundamental_segment",
        "fundamental_consensus",
        "daily_status",
        "corporate_actions",
        "restricted_release",
        "repurchase",
        "holder_trade",
        "pledge",
        "auction",
        "limit_pool",
        "chips_perf",
        "etf",
        "etf_minute",
        "etf_fundamental",
        "etf_tick",
        "index",
        "index_basic",
        "industry",
        "index_weights",
        "convertible",
    }
)

_EXCHANGE_SUFFIX_MAP: dict[str, str] = {
    ".XSHG": ".SH",
    ".XSHE": ".SZ",
    ".XBSE": ".BJ",
}

_BSE_PREFIXES = ("43", "83", "87", "92")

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

_INDEX_BASIC_COLUMNS: list[str] = [
    "ticker",
    "name",
    "category",
    "publisher",
    "base_date",
    "base_point",
    "list_date",
]

_THS_TYPE_MAP: dict[str, str] = {
    "I": "同花顺行业",
    "N": "同花顺概念",
    "TH": "同花顺主题",
    "S": "同花顺风格",
    "BB": "同花顺板块",
    "R": "同花顺地域",
    "ST": "同花顺其他",
}


def _normalize_qdc_ticker(value: str, *, fix_bse_xshe: bool = False) -> str:
    val = str(value).strip()
    if fix_bse_xshe and val.endswith(".XSHE") and val[:2] in _BSE_PREFIXES:
        return val[: -len(".XSHE")] + ".BJ"
    for src_suffix, dst_suffix in _EXCHANGE_SUFFIX_MAP.items():
        if val.endswith(src_suffix):
            return val[: -len(src_suffix)] + dst_suffix
    return _qualify_prefix_ticker(val)


def _safe_qdc_equity_ticker(value: Any, *, fix_bse_xshe: bool = True) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    val = str(value).strip()
    if not val:
        return ""
    if fix_bse_xshe and val.endswith(".XSHE") and val[:2] in _BSE_PREFIXES:
        return val[: -len(".XSHE")] + ".BJ"
    for src_suffix, dst_suffix in _EXCHANGE_SUFFIX_MAP.items():
        if val.endswith(src_suffix):
            return val[: -len(src_suffix)] + dst_suffix
    if "." in val:
        return val
    ex = PREFIX_EXCHANGE.get(val[:2])
    return f"{val}.{ex}" if ex else val


def _normalize_qdc_index_ticker(
    value: Any, *, default_bare_suffix: str | None = None
) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    val = str(value).strip()
    if not val:
        return ""
    for src_suffix, dst_suffix in _EXCHANGE_SUFFIX_MAP.items():
        if val.endswith(src_suffix):
            return val[: -len(src_suffix)] + dst_suffix
    if "." in val:
        return val
    if default_bare_suffix is not None:
        return f"{val}.{default_bare_suffix}"
    if val.startswith("000"):
        return f"{val}.SH"
    if val.startswith("399"):
        return f"{val}.SZ"
    if val.startswith("899"):
        return f"{val}.BJ"
    if val.startswith(("93", "92", "H")):
        return f"{val}.CSI"
    if val.startswith("98"):
        return f"{val}.CNI"
    if val.startswith(("801", "85")):
        return f"{val}.SI"
    if val.startswith("88"):
        return f"{val}.TI"
    return val


def _clean_nullable_str(series: pd.Series) -> pd.Series:
    def _clean_one(v: Any) -> str | None:
        if v is None or (isinstance(v, float) and pd.isna(v)):
            return None
        s = str(v).strip()
        if not s or s.lower() in {"none", "nan", "<na>", "nat"}:
            return None
        return s

    return series.map(_clean_one)


def _coalesce_columns(df: pd.DataFrame, candidates: tuple[str, ...]) -> pd.Series:
    out = pd.Series(None, index=df.index, dtype="object")
    for col in candidates:
        if col in df.columns:
            cleaned = df[col].where(df[col].notna(), None)
            out = out.where(out.notna(), cleaned)
    return out


def _normalize_stock_minute(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return _coerce_and_finalize_minute_bars(pd.DataFrame())

    df = raw_df.copy()
    if "ts" in df.columns:
        df["datetime"] = _ms_to_shanghai_datetime(df["ts"])
        df["trade_date"] = df["datetime"].dt.date
    elif "datetime" in df.columns:
        dt_series = pd.to_datetime(df["datetime"], errors="coerce")
        if getattr(dt_series.dtype, "tz", None) is not None:
            dt_series = dt_series.dt.tz_convert("Asia/Shanghai").dt.tz_localize(None)
        df["datetime"] = dt_series
        if "trade_date" not in df.columns:
            df["trade_date"] = df["datetime"].dt.date

    for alt in ("symbol", "ts_code", "code"):
        if alt in df.columns:
            df = df.rename(columns={alt: "ticker"})
            break

    raw_syms = df["ticker"].astype(str)
    sym_map = {s: _normalize_qdc_ticker(s) for s in raw_syms.unique()}
    valid_map = {v: validate_equity_ticker(v) for v in set(sym_map.values())}
    df["ticker"] = raw_syms.map(sym_map)
    df = df[df["ticker"].map(valid_map).fillna(False)].copy()
    return _coerce_and_finalize_minute_bars(df)


def _normalize_fundamental(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        out = pd.DataFrame(columns=_FUNDAMENTAL_COLUMNS)
        out["total_shares"] = pd.Series(dtype="int64")
        out["float_shares"] = pd.Series(dtype="int64")
        out["quality_flag"] = pd.Series(dtype="int64")
        return out

    df = raw_df.copy()
    for alt in ("symbol", "ts_code", "code"):
        if alt in df.columns:
            df = df.rename(columns={alt: "ticker"})
            break

    if "trade_date" not in df.columns and "date" in df.columns:
        df = df.rename(columns={"date": "trade_date"})

    df["ticker"] = df["ticker"].astype(str).map(_normalize_qdc_ticker)
    df = df[df["ticker"].map(validate_equity_ticker)].copy()
    df["trade_date"] = _safe_date_series(df["trade_date"])

    # pe_lyr 优先取 pe_latest_yr（与 Tushare pe 口径一致），缺失时回退 pe_static
    if "pe_latest_yr" in df.columns:
        pe_lyr = pd.to_numeric(df["pe_latest_yr"], errors="coerce")
        if "pe_static" in df.columns:
            pe_lyr = pe_lyr.fillna(pd.to_numeric(df["pe_static"], errors="coerce"))
        df["pe_lyr"] = pe_lyr
    elif "pe_static" in df.columns:
        df["pe_lyr"] = pd.to_numeric(df["pe_static"], errors="coerce")
    elif "pe_lyr" not in df.columns:
        df["pe_lyr"] = np.nan

    # pb 优先取 pb_excl_other_equity_mrq（与 Tushare pb 口径一致），缺失回退 pb
    if "pb_excl_other_equity_mrq" in df.columns:
        pb_val = pd.to_numeric(df["pb_excl_other_equity_mrq"], errors="coerce")
        if "pb" in df.columns:
            pb_val = pb_val.fillna(pd.to_numeric(df["pb"], errors="coerce"))
        df["pb"] = pb_val

    df = df.rename(
        columns={
            "market_cap": "total_market_cap",
            "circulating_market_cap": "float_market_cap",
            "circulating_shares": "float_shares",
        }
    )

    for col in (
        "total_market_cap",
        "float_market_cap",
        "pe_ttm",
        "pe_lyr",
        "pb",
        "ps_ttm",
        "total_shares",
        "float_shares",
    ):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        else:
            df[col] = np.nan

    # 剔除停牌或尚未挂牌导致的缺失/非正市值与股本行，确保符合 FUNDAMENTAL_SCHEMA 非空与 >0 契约
    valid_mask = (
        df["trade_date"].notna()
        & (df["total_market_cap"] > 0)
        & (df["float_market_cap"] > 0)
        & (df["total_shares"] > 0)
        & (df["float_shares"] > 0)
    )
    df = df.loc[valid_mask].copy()
    df["total_shares"] = df["total_shares"].round().astype("int64")
    df["float_shares"] = df["float_shares"].round().astype("int64")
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
    for alt in ("symbol", "ts_code", "code"):
        if alt in df.columns:
            df = df.rename(columns={alt: "ticker"})
            break

    if "trade_date" not in df.columns and "date" in df.columns:
        df = df.rename(columns={"date": "trade_date"})

    df["ticker"] = (
        df["ticker"]
        .astype(str)
        .map(lambda v: _normalize_qdc_ticker(v, fix_bse_xshe=True))
    )
    df = df[df["ticker"].map(validate_stock_ticker)].copy()
    df["trade_date"] = _safe_date_series(df["trade_date"])
    df = df[df["trade_date"].notna()].copy()

    for price_col in ("pre_close", "up_limit", "down_limit"):
        if price_col in df.columns:
            ser = pd.to_numeric(df[price_col], errors="coerce").astype("float64")
            df[price_col] = ser.where(ser > 0, np.nan)
        else:
            df[price_col] = np.nan

    # 清洗无涨跌幅限制日占位哨兵值（如 tushare.stk_limit 返回 up_limit=10000.0, down_limit=0.001/0.01）
    unlim_sentinel = df["up_limit"] >= 9999.0
    if unlim_sentinel.any():
        df.loc[unlim_sentinel, "up_limit"] = np.nan
        paired_down = unlim_sentinel & (df["down_limit"] <= 0.01)
        df.loc[paired_down, "down_limit"] = np.nan

    if "limit_pct" in df.columns:
        pct = pd.to_numeric(df["limit_pct"], errors="coerce").astype("float64")
        df["limit_pct"] = pct.where((pct >= 0) & (pct < 10.0), np.nan)
    else:
        valid_ratio = (df["pre_close"] > 0) & df["up_limit"].notna()
        limit_pct = pd.Series(np.nan, index=df.index, dtype="float64")
        limit_pct.loc[valid_ratio] = (
            (df.loc[valid_ratio, "up_limit"] / df.loc[valid_ratio, "pre_close"] - 1.0)
            .round(4)
            .clip(lower=0.0)
        )
        if "limit_status" in df.columns:
            unlim = df["limit_status"].astype(str) == "unverified_special"
            limit_pct = limit_pct.where(~unlim, np.nan)
        df["limit_pct"] = limit_pct

    def _bool_col(candidates: tuple[str, ...]) -> pd.Series:
        for c in candidates:
            if c in df.columns:
                return df[c].fillna(False).astype(bool)
        return pd.Series(False, index=df.index, dtype=bool)

    df["is_st"] = _bool_col(("is_st",))
    if "is_suspend" in df.columns:
        df["is_suspend"] = df["is_suspend"].fillna(False).astype(bool)
    elif "trading_state" in df.columns:
        df["is_suspend"] = df["trading_state"].fillna("traded").astype(str) != "traded"
    else:
        df["is_suspend"] = False

    df["is_limit_up"] = _bool_col(("is_limit_up", "close_limit_up"))
    df["is_limit_down"] = _bool_col(("is_limit_down", "close_limit_down"))
    df["touched_limit_up"] = _bool_col(("touched_limit_up", "touched_up"))
    df["touched_limit_down"] = _bool_col(("touched_limit_down", "touched_down"))
    df["is_xr"] = _bool_col(("is_xr",))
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
    if "progress" in df.columns:
        df = df[df["progress"].astype(str) == "实施分配"].copy()
    if df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    for alt in ("symbol", "ts_code", "code"):
        if alt in df.columns:
            df = df.rename(columns={alt: "ticker"})
            break

    raw_sym = df["ticker"].astype(str).str.strip()
    df["_bse_xshe_mirror"] = raw_sym.str.endswith(".XSHE") & raw_sym.str[:2].isin(
        _BSE_PREFIXES
    )
    df["ticker"] = raw_sym.map(lambda v: _normalize_qdc_ticker(v, fix_bse_xshe=True))
    df = df[df["ticker"].map(validate_equity_ticker)].copy()
    df["ex_date"] = _safe_date_series(df["ex_date"])
    df = df[df["ex_date"].notna()].copy()
    if df.empty:
        return _finalize_corporate_actions(pd.DataFrame())

    if df["_bse_xshe_mirror"].any():
        native_keys = df.loc[
            ~df["_bse_xshe_mirror"], ["ticker", "ex_date"]
        ].drop_duplicates()
        if not native_keys.empty:
            has_native = (
                df[["ticker", "ex_date"]]
                .merge(
                    native_keys.assign(_has_native=True),
                    on=["ticker", "ex_date"],
                    how="left",
                )["_has_native"]
                .astype("boolean")
                .fillna(False)
                .to_numpy()
            )
            df = df.loc[~(df["_bse_xshe_mirror"].to_numpy() & has_native)].copy()

    ann = (
        _safe_date_series(df["disclosure_date"])
        if "disclosure_date" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )
    if "plan_date" in df.columns:
        ann = ann.where(ann.notna(), _safe_date_series(df["plan_date"]))
    rec = (
        _safe_date_series(df["record_date"])
        if "record_date" in df.columns
        else pd.Series(None, index=df.index, dtype="object")
    )

    cash_10 = pd.to_numeric(df.get("cash"), errors="coerce").fillna(0.0)
    bonus_10 = pd.to_numeric(df.get("bonus_share"), errors="coerce").fillna(0.0)
    conv_10 = pd.to_numeric(df.get("convert_share"), errors="coerce").fillna(0.0)
    stock_10 = bonus_10 + conv_10

    parts: list[pd.DataFrame] = []

    cash_mask = cash_10 > 0
    if cash_mask.any():
        div_df = pd.DataFrame(
            {
                "ticker": df.loc[cash_mask, "ticker"].values,
                "ex_date": df.loc[cash_mask, "ex_date"].values,
                "event_type": "dividend",
                "announce_date": ann.loc[cash_mask].values,
                "record_date": rec.loc[cash_mask].values,
                "detail": [f"10派{v:.6g}元" for v in cash_10.loc[cash_mask]],
                "cash_dividend": (cash_10.loc[cash_mask] / 10.0).values,
                "stock_dividend": np.nan,
                "rights_price": np.nan,
                "rights_ratio": np.nan,
            }
        )
        parts.append(div_df)

    stock_mask = stock_10 > 0
    if stock_mask.any():
        details = []
        for b, c in zip(bonus_10.loc[stock_mask], conv_10.loc[stock_mask]):
            segs = []
            if b > 0:
                segs.append(f"送{b:.6g}")
            if c > 0:
                segs.append(f"转{c:.6g}")
            details.append(f"10{''.join(segs)}股" if segs else "10送转0股")
        bon_df = pd.DataFrame(
            {
                "ticker": df.loc[stock_mask, "ticker"].values,
                "ex_date": df.loc[stock_mask, "ex_date"].values,
                "event_type": "bonus",
                "announce_date": ann.loc[stock_mask].values,
                "record_date": rec.loc[stock_mask].values,
                "detail": details,
                "cash_dividend": np.nan,
                "stock_dividend": (stock_10.loc[stock_mask] / 10.0).values,
                "rights_price": np.nan,
                "rights_ratio": np.nan,
            }
        )
        parts.append(bon_df)

    if not parts:
        return _finalize_corporate_actions(pd.DataFrame())
    return _finalize_corporate_actions(pd.concat(parts, ignore_index=True))


def _normalize_industry_part(
    sub_df: pd.DataFrame, default_cls: str | None
) -> pd.DataFrame:
    if sub_df.empty:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    df = sub_df.copy()
    if default_cls == "sw" and "is_new" in df.columns:
        df = df[df["is_new"].astype(str) == "Y"].copy()
    if df.empty:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    if default_cls == "tdx":
        raw_sym = _coalesce_columns(
            df, ("symbol", "ts_code", "ticker", "code6", "code")
        )
    else:
        raw_sym = _coalesce_columns(df, ("ts_code", "symbol", "ticker", "code"))

    tickers = raw_sym.map(lambda v: _safe_qdc_equity_ticker(v, fix_bse_xshe=True))
    l1 = _clean_nullable_str(_coalesce_columns(df, ("l1_name", "industry_l1")))
    l2 = _clean_nullable_str(_coalesce_columns(df, ("l2_name", "industry_l2")))
    l3 = _clean_nullable_str(_coalesce_columns(df, ("l3_name", "industry_l3")))

    if default_cls == "tdx":
        eff_raw = _coalesce_columns(
            df, ("snapshot_date", "effective_date", "in_date", "trade_date")
        )
    else:
        eff_raw = _coalesce_columns(
            df, ("in_date", "effective_date", "snapshot_date", "trade_date")
        )
    eff_dates = _safe_date_series(eff_raw)

    if default_cls is not None:
        cls_series = pd.Series(default_cls, index=df.index, dtype="object")
    elif "classification" in df.columns:
        cls_series = _clean_nullable_str(df["classification"]).str.lower()
    else:
        cls_series = pd.Series("sw", index=df.index, dtype="object")

    valid_ticker = tickers.map(validate_equity_ticker).fillna(False)
    valid = (
        valid_ticker & l1.notna() & l2.notna() & cls_series.notna() & eff_dates.notna()
    )
    if not valid.any():
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    return pd.DataFrame(
        {
            "ticker": tickers.loc[valid].values,
            "industry_l1": l1.loc[valid].values,
            "industry_l2": l2.loc[valid].values,
            "industry_l3": l3.loc[valid].values,
            "classification": cls_series.loc[valid].values,
            "effective_date": eff_dates.loc[valid].values,
        }
    )


def _normalize_industry(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    parts: list[pd.DataFrame] = []
    if "_classification_src" in raw_df.columns:
        for src_kind in ("sw", "tdx"):
            sub = raw_df[raw_df["_classification_src"] == src_kind]
            if not sub.empty:
                norm_part = _normalize_industry_part(sub, src_kind)
                if not norm_part.empty:
                    parts.append(norm_part)
        other = raw_df[~raw_df["_classification_src"].isin(["sw", "tdx"])]
        if not other.empty:
            norm_part = _normalize_industry_part(other, None)
            if not norm_part.empty:
                parts.append(norm_part)
    elif "classification" in raw_df.columns:
        norm_part = _normalize_industry_part(raw_df, None)
        if not norm_part.empty:
            parts.append(norm_part)
    elif "snapshot_date" in raw_df.columns or "tdx_code" in raw_df.columns:
        norm_part = _normalize_industry_part(raw_df, "tdx")
        if not norm_part.empty:
            parts.append(norm_part)
    else:
        norm_part = _normalize_industry_part(raw_df, "sw")
        if not norm_part.empty:
            parts.append(norm_part)

    if not parts:
        return pd.DataFrame(columns=_INDUSTRY_COLUMNS)

    out = pd.concat(parts, ignore_index=True)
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
    raw_idx = _coalesce_columns(df, ("index_code", "index_ticker"))
    index_codes = raw_idx.map(_normalize_qdc_index_ticker)

    raw_comp = _coalesce_columns(
        df, ("component_code", "con_code", "ts_code", "symbol", "ticker", "code")
    )
    tickers = raw_comp.map(lambda v: _safe_qdc_equity_ticker(v, fix_bse_xshe=True))

    td_raw = _coalesce_columns(df, ("trade_date", "date", "d"))
    trade_dates = _safe_date_series(td_raw)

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


def _normalize_index_basic_part(
    sub_df: pd.DataFrame, src_kind: str | None
) -> pd.DataFrame:
    if sub_df.empty:
        out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
        out["base_point"] = pd.Series(dtype="float64")
        return out

    df = sub_df.copy()
    is_sw = src_kind == "sw" or (
        src_kind is None and "index_code" in df.columns and "index_name" in df.columns
    )
    if is_sw:
        raw_code = _coalesce_columns(df, ("index_code", "ts_code", "ticker"))
        tickers = raw_code.map(
            lambda v: _normalize_qdc_index_ticker(v, default_bare_suffix="SI")
        )
        names = _clean_nullable_str(_coalesce_columns(df, ("index_name", "name")))
        cats = _clean_nullable_str(_coalesce_columns(df, ("index_type", "category")))
        cats = cats.fillna("申万指数")
        pubs = _clean_nullable_str(_coalesce_columns(df, ("publisher",))).fillna(
            "申万宏源研究所"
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
    else:
        if "exchange" in df.columns:
            ex = df["exchange"].astype(str).str.upper()
            df = df[df["exchange"].isna() | (ex == "A")].copy()
        if df.empty:
            out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
            out["base_point"] = pd.Series(dtype="float64")
            return out
        raw_code = _coalesce_columns(df, ("ts_code", "ticker", "index_code"))
        tickers = raw_code.map(
            lambda v: _normalize_qdc_index_ticker(v, default_bare_suffix="TI")
        )
        names = _clean_nullable_str(_coalesce_columns(df, ("name", "index_name")))
        raw_type = _clean_nullable_str(_coalesce_columns(df, ("type",)))
        mapped_cat = raw_type.map(lambda v: _THS_TYPE_MAP.get(v, v) if v else None)
        cats = mapped_cat.where(
            mapped_cat.notna(),
            _clean_nullable_str(_coalesce_columns(df, ("category",))),
        ).fillna("同花顺指数")
        pubs = _clean_nullable_str(_coalesce_columns(df, ("publisher",))).fillna(
            "同花顺"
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

    return pd.DataFrame(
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


def _normalize_index_basic(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
        out["base_point"] = pd.Series(dtype="float64")
        return out

    parts: list[pd.DataFrame] = []
    if "_src_kind" in raw_df.columns:
        for src_kind in ("sw", "ths"):
            sub = raw_df[raw_df["_src_kind"] == src_kind]
            if not sub.empty:
                part = _normalize_index_basic_part(sub, src_kind)
                if not part.empty:
                    parts.append(part)
        other = raw_df[~raw_df["_src_kind"].isin(["sw", "ths"])]
        if not other.empty:
            part = _normalize_index_basic_part(other, None)
            if not part.empty:
                parts.append(part)
    else:
        part = _normalize_index_basic_part(raw_df, None)
        if not part.empty:
            parts.append(part)

    if not parts:
        out = pd.DataFrame(columns=_INDEX_BASIC_COLUMNS)
        out["base_point"] = pd.Series(dtype="float64")
        return out

    out = pd.concat(parts, ignore_index=True)
    return (
        out.reindex(columns=_INDEX_BASIC_COLUMNS)
        .drop_duplicates(subset=["ticker"], keep="first")
        .sort_values("ticker", kind="mergesort")
        .reset_index(drop=True)
    )


def _extract_valid_tickers(
    raw_df: pd.DataFrame,
    candidates: tuple[str, ...],
    validator: Any = validate_stock_ticker,
    *,
    fix_bse_xshe: bool = True,
) -> tuple[pd.Series, pd.Series]:
    sym_col = next((c for c in candidates if c in raw_df.columns), None)
    if sym_col is None:
        empty_s = pd.Series([], dtype="object")
        return empty_s, pd.Series([], dtype="bool")
    raw_syms = raw_df[sym_col].astype(str)
    sym_map = {
        s: _safe_qdc_equity_ticker(s, fix_bse_xshe=fix_bse_xshe)
        for s in raw_syms.unique()
    }
    tickers = raw_syms.map(sym_map)
    valid_map = {v: bool(validator(v)) for v in set(sym_map.values())}
    return tickers, tickers.map(valid_map).fillna(False)


def _float_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            return pd.to_numeric(df[col], errors="coerce").astype("float64")
    return pd.Series(np.nan, index=df.index, dtype="float64")


def _str_col(
    df: pd.DataFrame,
    candidates: tuple[str, ...],
    default: str | None = None,
) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            cleaned = _clean_nullable_str(df[col])
            if default is not None:
                return cleaned.fillna(default)
            return cleaned
    if default is not None:
        return pd.Series(default, index=df.index, dtype="object")
    return pd.Series(None, index=df.index, dtype="object")


def _date_col(df: pd.DataFrame, candidates: tuple[str, ...]) -> pd.Series:
    for col in candidates:
        if col in df.columns:
            return _safe_date_series(df[col])
    return pd.Series(pd.NaT, index=df.index, dtype="object")


def _normalize_pit_statement(
    raw_df: pd.DataFrame,
    *,
    columns: list[str],
    field_map: dict[str, tuple[str, ...]],
) -> pd.DataFrame:
    if raw_df.empty:
        return pd.DataFrame(columns=columns)
    tickers, mask = _extract_valid_tickers(
        raw_df, ("symbol", "ts_code", "SECUCODE", "code")
    )
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=columns)

    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["report_date"] = _date_col(df, ("report_date", "REPORT_DATE"))
    out["ann_date"] = _date_col(df, ("notice_date", "NOTICE_DATE", "ann_date"))
    out["f_ann_date"] = _date_col(df, ("NOTICE_DATE_1", "f_ann_date"))
    out["statement_type"] = _str_col(df, ("REPORT_TYPE", "statement_type"), default="1")
    out["comp_type"] = _str_col(df, ("ORG_TYPE", "comp_type"))
    for target_col, src_candidates in field_map.items():
        out[target_col] = _float_col(df, src_candidates)

    out = out[out["report_date"].notna() & out["ann_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=columns)
    pk = ["ticker", "report_date", "ann_date", "statement_type"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[columns].reset_index(drop=True)


_INCOME_FIELD_MAP: dict[str, tuple[str, ...]] = {
    "basic_eps": ("BASIC_EPS", "basic_eps"),
    "diluted_eps": ("DILUTED_EPS", "diluted_eps"),
    "total_revenue": ("TOTAL_OPERATE_INCOME", "total_revenue"),
    "revenue": ("OPERATE_INCOME", "revenue"),
    "total_cogs": ("TOTAL_OPERATE_COST", "total_cogs"),
    "operate_profit": ("OPERATE_PROFIT", "operate_profit"),
    "total_profit": ("TOTAL_PROFIT", "total_profit"),
    "net_profit": ("NETPROFIT", "net_profit"),
    "net_profit_attr_p": ("PARENT_NETPROFIT", "net_profit_attr_p"),
    "net_profit_dedt": ("DEDUCT_PARENT_NETPROFIT", "net_profit_dedt"),
    "rd_exp": ("RESEARCH_EXPENSE", "ME_RESEARCH_EXPENSE", "rd_exp"),
    "ebit": ("EBIT", "ebit"),
    "ebitda": ("EBITDA", "ebitda"),
}

_BALANCE_FIELD_MAP: dict[str, tuple[str, ...]] = {
    "total_assets": ("TOTAL_ASSETS", "total_assets"),
    "total_cur_assets": ("TOTAL_CURRENT_ASSETS", "total_cur_assets"),
    "total_nca": ("TOTAL_NONCURRENT_ASSETS", "total_nca"),
    "money_cap": ("MONETARYFUNDS", "CASH_DEPOSIT_PBC", "money_cap"),
    "accounts_receiv": ("ACCOUNTS_RECE", "RECEIVABLES", "accounts_receiv"),
    "inventories": ("INVENTORY", "inventories"),
    "total_liab": ("TOTAL_LIABILITIES", "total_liab"),
    "total_cur_liab": ("TOTAL_CURRENT_LIAB", "total_cur_liab"),
    "total_ncl": ("TOTAL_NONCURRENT_LIAB", "total_ncl"),
    "total_hldr_eqy_exc_min_int": (
        "TOTAL_PARENT_EQUITY",
        "total_hldr_eqy_exc_min_int",
    ),
    "total_hldr_eqy_inc_min_int": ("TOTAL_EQUITY", "total_hldr_eqy_inc_min_int"),
    "total_share": ("SHARE_CAPITAL", "total_share"),
}

_CASHFLOW_FIELD_MAP: dict[str, tuple[str, ...]] = {
    "n_cashflow_act": ("NETCASH_OPERATE", "n_cashflow_act"),
    "n_cashflow_inv_act": ("NETCASH_INVEST", "n_cashflow_inv_act"),
    "n_cash_flows_fnc_act": ("NETCASH_FINANCE", "n_cash_flows_fnc_act"),
    "c_fr_sale_sg": ("SALES_SERVICES", "c_fr_sale_sg"),
    "c_paid_to_for_empl": ("PAY_STAFF_CASH", "c_paid_to_for_empl"),
    "c_pay_acq_const_fiolta": ("CONSTRUCT_LONG_ASSET", "c_pay_acq_const_fiolta"),
    "free_cashflow": ("FREE_CASHFLOW", "free_cashflow"),
    "n_incr_cash_cash_equ": ("CCE_ADD", "n_incr_cash_cash_equ"),
}


def _normalize_fundamental_indicator(raw_df: pd.DataFrame) -> pd.DataFrame:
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
    tickers, mask = _extract_valid_tickers(
        raw_df, ("SECUCODE", "symbol", "ts_code", "code")
    )
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["report_date"] = _date_col(df, ("REPORT_DATE", "report_date"))
    out["ann_date"] = _date_col(df, ("NOTICE_DATE", "notice_date", "ann_date"))
    out["roe"] = _float_col(df, ("ROEJQ", "ROE", "roe"))
    out["roe_waa"] = _float_col(df, ("ROEJQ", "roe_waa"))
    out["roe_dt"] = _float_col(df, ("ROEKCJQ", "roe_dt"))
    out["roa"] = _float_col(df, ("ZZCJLL", "ROA", "roa"))
    out["roic"] = _float_col(df, ("ROIC", "roic"))
    out["grossprofit_margin"] = _float_col(df, ("XSMLL", "grossprofit_margin"))
    out["netprofit_margin"] = _float_col(df, ("XSJLL", "netprofit_margin"))
    out["debt_to_assets"] = _float_col(df, ("ZCFZL", "debt_to_assets"))
    out["current_ratio"] = _float_col(df, ("LD", "current_ratio"))
    out["quick_ratio"] = _float_col(df, ("SD", "GUARD_SPEED_RATIO", "quick_ratio"))
    out["assets_turn"] = _float_col(df, ("TOAZZL", "assets_turn"))
    out["netprofit_yoy"] = _float_col(df, ("PARENTNETPROFITTZ", "netprofit_yoy"))
    out["or_yoy"] = _float_col(df, ("TOTALOPERATEREVETZ", "or_yoy"))
    out["audit_result"] = _str_col(df, ("OPINION_TYPE", "audit_result"))
    out = out[out["report_date"].notna() & out["ann_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "report_date", "ann_date"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_fundamental_segment(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "report_date",
        "ann_date",
        "segment_type",
        "segment_name",
        "bz_sales",
        "bz_profit",
        "bz_cost",
        "sales_ratio",
        "gross_margin",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(raw_df, ("symbol", "ts_code", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["report_date"] = _date_col(df, ("report_date", "REPORT_DATE"))
    out["ann_date"] = _date_col(df, ("ann_date", "notice_date"))
    out["segment_type"] = _str_col(
        df, ("category_type", "segment_type"), default="UNKNOWN"
    )
    out["segment_name"] = _str_col(
        df, ("main_business_composition", "segment_name"), default="UNKNOWN"
    )
    out["bz_sales"] = _float_col(df, ("operating_revenue", "bz_sales"))
    out["bz_profit"] = _float_col(df, ("operating_profit", "bz_profit"))
    out["bz_cost"] = _float_col(df, ("operating_cost", "bz_cost"))
    out["sales_ratio"] = _float_col(df, ("revenue_ratio", "sales_ratio"))
    out["gross_margin"] = _float_col(df, ("gross_margin",))
    out = out[out["report_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "report_date", "segment_type", "segment_name"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_fundamental_consensus(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "trade_date",
        "visible_from",
        "eps_fy0",
        "eps_fy1",
        "eps_fy2",
        "eps_fwd12m",
        "eps_fy1_n",
        "eps_fy1_std",
        "eps_fy1_up_3m",
        "eps_fy1_down_3m",
        "rating_score",
        "tp_median",
        "quality_flag",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(
        raw_df, ("symbol", "stock_code", "ts_code", "code")
    )
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _date_col(df, ("trade_date", "date"))
    out["visible_from"] = _date_col(df, ("visible_from", "latest_report_date"))
    for c in (
        "eps_fy0",
        "eps_fy1",
        "eps_fy2",
        "eps_fwd12m",
        "eps_fy1_n",
        "eps_fy1_std",
        "eps_fy1_up_3m",
        "eps_fy1_down_3m",
        "rating_score",
        "tp_median",
    ):
        out[c] = _float_col(df, (c,))
    out["quality_flag"] = np.int64(0)
    out = out[out["trade_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_restricted_release(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "ann_date",
        "float_date",
        "holder_name",
        "float_share",
        "float_ratio",
        "share_type",
        "is_announced",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(raw_df, ("ts_code", "symbol", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["ann_date"] = _date_col(df, ("ann_date",))
    out["float_date"] = _date_col(df, ("float_date", "unlock_date"))
    out["holder_name"] = _str_col(df, ("holder_name", "name"), default="UNKNOWN")
    out["float_share"] = (
        _float_col(df, ("float_share", "unlock_quantity")).fillna(0.0).clip(lower=0.0)
    )
    out["float_ratio"] = _float_col(
        df, ("float_ratio", "pre_unlock_market_cap_ratio")
    ).clip(lower=0.0)
    out["share_type"] = _str_col(
        df, ("share_type", "restricted_share_type"), default="UNKNOWN"
    )
    out["is_announced"] = out["ann_date"].notna().astype(bool)
    out = out[out["float_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "float_date", "holder_name", "share_type"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_repurchase(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "ann_date",
        "end_date",
        "proc",
        "exp_date",
        "vol",
        "amount",
        "high_limit",
        "low_limit",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(raw_df, ("ts_code", "symbol", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["ann_date"] = _date_col(df, ("ann_date",))
    out["end_date"] = _date_col(df, ("end_date",))
    out["proc"] = _str_col(df, ("proc",), default="UNKNOWN")
    out["exp_date"] = _date_col(df, ("exp_date",))
    for c in ("vol", "amount", "high_limit", "low_limit"):
        out[c] = _float_col(df, (c,)).clip(lower=0.0)
    out = out[out["ann_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "ann_date", "proc"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_holder_trade(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "ann_date",
        "holder_name",
        "holder_type",
        "in_de",
        "change_vol",
        "change_ratio",
        "after_share",
        "avg_price",
        "begin_date",
        "close_date",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(raw_df, ("ts_code", "symbol", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["ann_date"] = _date_col(df, ("ann_date",))
    out["holder_name"] = _str_col(df, ("holder_name",), default="UNKNOWN")
    out["holder_type"] = _str_col(df, ("holder_type",))
    raw_inde = _str_col(df, ("in_de",), default="IN").astype(str).str.upper()
    out["in_de"] = np.where(raw_inde.str.contains("DE|减"), "DE", "IN")
    for c in ("change_vol", "change_ratio", "after_share", "avg_price"):
        out[c] = _float_col(df, (c,)).clip(lower=0.0)
    out["begin_date"] = _date_col(df, ("begin_date",))
    out["close_date"] = _date_col(df, ("close_date",))
    out = out[out["ann_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "ann_date", "holder_name", "in_de"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_pledge(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "ann_date",
        "holder_name",
        "pledge_amount",
        "start_date",
        "end_date",
        "is_release",
        "pledge_ratio",
        "freeze_type",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(raw_df, ("symbol", "ts_code", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["ann_date"] = _date_col(df, ("ann_date",))
    out["holder_name"] = _str_col(df, ("holder_name",), default="UNKNOWN")
    out["pledge_amount"] = _float_col(df, ("pledge_amount", "pledge_shares")).clip(
        lower=0.0
    )
    out["start_date"] = _date_col(df, ("start_date", "begin_date"))
    out["end_date"] = _date_col(df, ("end_date",))
    rel_col = (
        df["is_release"]
        if "is_release" in df.columns
        else pd.Series(False, index=df.index)
    )
    out["is_release"] = rel_col.fillna(False).astype(bool)
    out["pledge_ratio"] = _float_col(df, ("pledge_ratio",)).clip(lower=0.0)
    out["freeze_type"] = _str_col(df, ("freeze_type",))
    out = out[out["ann_date"].notna() & out["start_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "ann_date", "holder_name", "start_date"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_auction(raw_df: pd.DataFrame) -> pd.DataFrame:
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
    tickers, mask = _extract_valid_tickers(raw_df, ("symbol", "ts_code", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _date_col(df, ("trade_date", "date"))
    out["auction_session"] = _str_col(df, ("auction_session",), default="open")
    out["price"] = _float_col(df, ("auction_price", "price"))
    out["pre_close"] = _float_col(df, ("pre_close",))
    out["pct_chg"] = _float_col(df, ("auction_change", "pct_chg"))
    out["volume"] = (
        _float_col(df, ("auction_volume", "volume"))
        .fillna(0.0)
        .clip(lower=0.0)
        .round()
        .astype("int64")
    )
    out["amount"] = (
        _float_col(df, ("auction_amount", "amount")).fillna(0.0).clip(lower=0.0)
    )
    out["turnover_rate"] = _float_col(
        df, ("auction_turnover_rate", "turnover_rate")
    ).clip(lower=0.0)
    out["volume_ratio"] = _float_col(
        df, ("call_auction_vol_ratio", "volume_ratio")
    ).clip(lower=0.0)
    out["quality_flag"] = np.int64(0)
    out = out[
        out["trade_date"].notna() & out["price"].notna() & (out["price"] > 0)
    ].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date", "auction_session"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_limit_pool(raw_df: pd.DataFrame) -> pd.DataFrame:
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
    tickers, mask = _extract_valid_tickers(raw_df, ("symbol", "ts_code", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _date_col(df, ("trade_date", "date"))
    if "pool_type" in df.columns:
        out["pool_type"] = _str_col(df, ("pool_type",), default="up")
    else:
        has_down = (
            _clean_nullable_str(df["limit_down_time"]).notna()
            if "limit_down_time" in df.columns
            else pd.Series(False, index=df.index)
        )
        has_up = (
            _clean_nullable_str(df["limit_up_time"]).notna()
            if "limit_up_time" in df.columns
            else pd.Series(False, index=df.index)
        )
        out["pool_type"] = np.where(
            has_down & ~has_up, "down", np.where(has_up, "up", "break")
        )
    out["first_time"] = _str_col(
        df, ("board_start_time", "limit_up_time", "first_time")
    )
    out["last_time"] = _str_col(df, ("last_limit_up_time", "last_time"))
    out["open_times"] = _float_col(df, ("open_times",)).clip(lower=0.0)
    out["streak_days"] = _float_col(df, ("limit_up_streak", "streak_days")).clip(
        lower=0.0
    )
    out["seal_amount"] = _float_col(
        df, ("max_blocked_orders", "limit_up_buy_amount", "seal_amount")
    ).clip(lower=0.0)
    out["theme"] = _str_col(df, ("sector", "tag", "theme"))
    out["quality_flag"] = np.int64(0)
    out = out[out["trade_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date", "pool_type"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_chips_perf(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "trade_date",
        "his_low",
        "his_high",
        "cost_5pct",
        "cost_15pct",
        "cost_50pct",
        "cost_85pct",
        "cost_95pct",
        "weight_avg",
        "winner_rate",
        "quality_flag",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(raw_df, ("ts_code", "symbol", "code"))
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _date_col(df, ("trade_date", "date"))
    for c in (
        "his_low",
        "his_high",
        "cost_5pct",
        "cost_15pct",
        "cost_50pct",
        "cost_85pct",
        "cost_95pct",
        "weight_avg",
    ):
        s = _float_col(df, (c,))
        out[c] = s.where(s > 0)
    out["winner_rate"] = _float_col(df, ("winner_rate",)).clip(lower=0.0)
    out["quality_flag"] = np.int64(0)
    out = out[out["trade_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_etf_fundamental(raw_df: pd.DataFrame) -> pd.DataFrame:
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
    df = raw_df.copy()
    if "ticker" not in df.columns:
        ex = (
            df["exchange"]
            .astype(str)
            .str.upper()
            .map({"SSE": ".SH", "SZSE": ".SZ"})
            .fillna("")
            if "exchange" in df.columns
            else pd.Series("", index=df.index)
        )
        code_col = next(
            (c for c in ("code", "symbol", "ts_code") if c in df.columns), None
        )
        if code_col is None:
            return pd.DataFrame(columns=cols)
        raw_code = df[code_col].astype(str).str.strip()
        df["ticker"] = np.where(
            raw_code.str.contains(".", regex=False),
            raw_code.map(lambda s: _normalize_qdc_ticker(s, fix_bse_xshe=False)),
            raw_code + ex,
        )
    mask = df["ticker"].astype(str).map(validate_etf_ticker)
    df = df[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = df["ticker"].values
    out["trade_date"] = _date_col(df, ("trade_date", "date"))
    for c in ("unit_nav", "accum_nav", "nav_adj_factor", "iopv"):
        out[c] = _float_col(df, (c,))
    shares = _float_col(df, ("total_shares", "shares")).clip(lower=0.0)
    out["total_shares"] = shares
    if "total_nav" in df.columns:
        out["total_nav"] = _float_col(df, ("total_nav",)).clip(lower=0.0)
    elif "close" in df.columns:
        close_px = _float_col(df, ("close",))
        out["total_nav"] = (shares * close_px).where(close_px > 0)
    else:
        out["total_nav"] = np.nan
    out["quality_flag"] = np.int64(0)
    out = out[out["trade_date"].notna()].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def _normalize_etf_minute(raw_df: pd.DataFrame) -> pd.DataFrame:
    if raw_df.empty:
        return _coerce_and_finalize_minute_bars(pd.DataFrame())
    df = raw_df.copy()
    if "ts" in df.columns:
        df["datetime"] = _ms_to_shanghai_datetime(df["ts"])
        df["trade_date"] = _ms_to_shanghai_date(df["ts"])
        df = df.drop(columns=[c for c in ("ts", "trade_day", "d") if c in df.columns])
    tickers, mask = _extract_valid_tickers(
        df,
        ("symbol", "ts_code", "code", "ticker"),
        validator=validate_etf_ticker,
        fix_bse_xshe=False,
    )
    df = df.loc[mask].copy()
    df["ticker"] = tickers.loc[mask].values
    df = df.drop(columns=[c for c in ("symbol", "ts_code", "code") if c in df.columns])
    return _coerce_and_finalize_minute_bars(df)


def _normalize_etf_tick(raw_df: pd.DataFrame) -> pd.DataFrame:
    cols = [
        "ticker",
        "trade_date",
        "datetime",
        "seq",
        "price",
        "volume",
        "amount",
        "bs_flag",
        "quality_flag",
    ]
    if raw_df.empty:
        return pd.DataFrame(columns=cols)
    tickers, mask = _extract_valid_tickers(
        raw_df,
        ("code", "symbol", "ts_code", "ticker"),
        validator=validate_etf_ticker,
        fix_bse_xshe=False,
    )
    df = raw_df.loc[mask].copy()
    if df.empty:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(index=df.index)
    out["ticker"] = tickers.loc[mask].values
    out["trade_date"] = _date_col(df, ("trade_date", "date"))
    if "datetime" in df.columns:
        out["datetime"] = pd.to_datetime(df["datetime"], errors="coerce")
    elif "t" in df.columns:
        dt_str = out["trade_date"].astype(str) + " " + df["t"].astype(str).str.strip()
        out["datetime"] = pd.to_datetime(dt_str, errors="coerce")
    else:
        out["datetime"] = pd.NaT
    out["seq"] = pd.to_numeric(df.get("seq"), errors="coerce").fillna(0).astype("int64")
    out["price"] = _float_col(df, ("price",))
    out["volume"] = (
        pd.to_numeric(df.get("volume"), errors="coerce")
        .fillna(0)
        .clip(lower=0)
        .astype("int64")
    )
    if "amount" in df.columns:
        out["amount"] = _float_col(df, ("amount",)).fillna(0.0).clip(lower=0.0)
    else:
        out["amount"] = (out["price"] * out["volume"]).fillna(0.0).clip(lower=0.0)
    bs_raw = df["bs"] if "bs" in df.columns else df.get("bs_flag", "N")
    bs_s = pd.Series(bs_raw, index=df.index)
    if pd.api.types.is_numeric_dtype(bs_s):
        out["bs_flag"] = bs_s.map({1: "B", 2: "S", -1: "S", 0: "N"}).fillna("N")
    else:
        out["bs_flag"] = (
            bs_s.astype(str)
            .str.upper()
            .where(bs_s.astype(str).str.upper().isin(["B", "S", "N", "A"]), "N")
        )
    out["quality_flag"] = np.int64(0)
    out = out[
        out["trade_date"].notna() & out["datetime"].notna() & (out["price"] > 0)
    ].copy()
    if out.empty:
        return pd.DataFrame(columns=cols)
    pk = ["ticker", "trade_date", "seq"]
    out = out.sort_values(pk, kind="mergesort").drop_duplicates(subset=pk, keep="last")
    return out[cols].reset_index(drop=True)


def normalize(dataset: str, raw_df: pd.DataFrame) -> pd.DataFrame:
    """将 QDC 原始数据转换为平台规范表格式。"""
    if dataset not in _SUPPORTED_DATASETS:
        raise ValueError(f"unsupported dataset: {dataset!r}")

    if dataset == "stock_minute":
        return _normalize_stock_minute(raw_df)
    if dataset == "fundamental":
        return _normalize_fundamental(raw_df)
    if dataset == "fundamental_income":
        return _normalize_pit_statement(
            raw_df,
            columns=[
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
            field_map=_INCOME_FIELD_MAP,
        )
    if dataset == "fundamental_balance":
        return _normalize_pit_statement(
            raw_df,
            columns=[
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
            field_map=_BALANCE_FIELD_MAP,
        )
    if dataset == "fundamental_cashflow":
        return _normalize_pit_statement(
            raw_df,
            columns=[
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
            field_map=_CASHFLOW_FIELD_MAP,
        )
    if dataset == "fundamental_indicator":
        return _normalize_fundamental_indicator(raw_df)
    if dataset == "fundamental_segment":
        return _normalize_fundamental_segment(raw_df)
    if dataset == "fundamental_consensus":
        return _normalize_fundamental_consensus(raw_df)
    if dataset == "daily_status":
        return _normalize_daily_status(raw_df)
    if dataset == "corporate_actions":
        return _normalize_corporate_actions(raw_df)
    if dataset == "restricted_release":
        return _normalize_restricted_release(raw_df)
    if dataset == "repurchase":
        return _normalize_repurchase(raw_df)
    if dataset == "holder_trade":
        return _normalize_holder_trade(raw_df)
    if dataset == "pledge":
        return _normalize_pledge(raw_df)
    if dataset == "auction":
        return _normalize_auction(raw_df)
    if dataset == "limit_pool":
        return _normalize_limit_pool(raw_df)
    if dataset == "chips_perf":
        return _normalize_chips_perf(raw_df)
    if dataset == "etf_fundamental":
        return _normalize_etf_fundamental(raw_df)
    if dataset == "etf_minute":
        return _normalize_etf_minute(raw_df)
    if dataset == "etf_tick":
        return _normalize_etf_tick(raw_df)
    if dataset == "industry":
        return _normalize_industry(raw_df)
    if dataset == "index_weights":
        return _normalize_index_weights(raw_df)
    if dataset == "index_basic":
        return _normalize_index_basic(raw_df)

    df = raw_df.copy()

    # 重命名前合并多个候选日期列，避免列名重复
    if "ts" in df.columns:
        df["trade_date"] = _ms_to_shanghai_date(df["ts"])
        drop_extra = [c for c in ("ts", "trade_day", "d") if c in df.columns]
        if drop_extra:
            df = df.drop(columns=drop_extra)

    # 代码列优先级：symbol -> ts_code -> code
    for alt in ("symbol", "ts_code", "code"):
        if alt in df.columns:
            if alt != "ticker":
                df = df.rename(columns={alt: "ticker"})
            break

    # 复权因子优先级：hfq_factor -> adj_factor -> adjfactor
    if "hfq_factor" in df.columns:
        if "adj_factor" in df.columns:
            df["hfq_factor"] = df["hfq_factor"].fillna(df["adj_factor"])
            df = df.drop(columns=["adj_factor"])
        if "adjfactor" in df.columns:
            df["hfq_factor"] = df["hfq_factor"].fillna(df["adjfactor"])
            df = df.drop(columns=["adjfactor"])
        df = df.rename(columns={"hfq_factor": "adjfactor"})
    elif "adj_factor" in df.columns:
        if "adjfactor" in df.columns:
            df["adj_factor"] = df["adj_factor"].fillna(df["adjfactor"])
            df = df.drop(columns=["adjfactor"])
        df = df.rename(columns={"adj_factor": "adjfactor"})

    col_map = SOURCE_COLUMN_MAP["qdc"]
    df = df.rename(
        columns={
            k: v for k, v in col_map.items() if k in df.columns and v not in df.columns
        }
    )

    if "ticker" in df.columns and len(df) > 0:
        fix_bse = dataset == "stock"
        raw_syms = df["ticker"].astype(str)
        sym_map = {
            s: _normalize_qdc_ticker(s, fix_bse_xshe=fix_bse) for s in raw_syms.unique()
        }
        df["ticker"] = raw_syms.map(sym_map)
        if dataset == "stock":
            valid_map = {v: validate_stock_ticker(v) for v in set(sym_map.values())}
            df = df[df["ticker"].map(valid_map).fillna(False)].copy()
        elif dataset == "index":
            df = df[~df["ticker"].astype(str).str.endswith(".TI")].copy()

    if "trade_date" in df.columns and len(df) > 0:
        non_null = df["trade_date"].dropna()
        if not pd.api.types.is_object_dtype(df["trade_date"]) or isinstance(
            non_null.iloc[0] if len(non_null) else None,
            str,
        ):
            df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date

    return _coerce_and_finalize_bars(df)
