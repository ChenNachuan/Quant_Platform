"""基于 ChenNachuan/AMQI 的 16 维低换手慢/中频因子（Polars 向量化实现）。"""

from __future__ import annotations

from typing import Sequence

import numpy as np
import pandas as pd
import polars as pl

from research.factor.interface import Factor

AMQI_SLOW_FACTOR_NAMES: tuple[str, ...] = (
    "sp_ttm",
    "ep_lyr",
    "ep_ttm_lyr_diff",
    "ep_change_60d",
    "bp_change_60d",
    "ln_float_mcap",
    "momentum_12m_skip",
    "max_price_52w_ratio",
    "monthly_excess_reversal",
    "beta_120d",
    "downside_beta_120d",
    "idio_vol_60d",
    "cvar_60d",
    "turnover_60d_mean",
    "turnover_cv_60d",
    "cv_illiq_60d",
)


def _to_polars_daily(
    df: pd.DataFrame | pl.DataFrame | pl.LazyFrame,
    *,
    date_alias: str = "date",
) -> pl.LazyFrame:
    lf = df.lazy() if isinstance(df, pl.DataFrame) else (
        df if isinstance(df, pl.LazyFrame) else pl.from_pandas(df).lazy()
    )
    cols = lf.collect_schema().names()
    if "trade_date" in cols and date_alias not in cols:
        lf = lf.rename({"trade_date": date_alias})
    return lf.with_columns(pl.col(date_alias).cast(pl.Date))


def compute_amqi_slow_factors_polars(
    bars_daily: pd.DataFrame | pl.DataFrame | pl.LazyFrame,
    fundamental: pd.DataFrame | pl.DataFrame | pl.LazyFrame,
    index_bars: pd.DataFrame | pl.DataFrame | pl.LazyFrame | None = None,
    *,
    benchmark_ticker: str = "000300.SH",
) -> pl.LazyFrame:
    """用 Polars LazyFrame 流式计算全部 16 维 AMQI 慢/中频日频因子。"""
    lf_bars = _to_polars_daily(bars_daily)
    bar_cols = lf_bars.collect_schema().names()
    has_adj = "adjfactor" in bar_cols
    has_turn = "turnover" in bar_cols
    has_amt = "amount" in bar_cols

    lf_fund_raw = _to_polars_daily(fundamental).sort(["ticker", "date"])
    lf_fcap = lf_fund_raw.select(
        ["date", "ticker", pl.col("float_market_cap").cast(pl.Float64).alias("_fcap")]
    )

    lf_bars = lf_bars.join(lf_fcap, on=["date", "ticker"], how="left").sort(["ticker", "date"]).with_columns(
        (
            pl.col("close").cast(pl.Float64) * pl.col("adjfactor").cast(pl.Float64)
            if has_adj
            else pl.col("close").cast(pl.Float64)
        ).alias("_close_adj"),
    ).with_columns(
        (pl.col("_close_adj") / pl.col("_close_adj").shift(1).over("ticker") - 1.0).alias("_ret"),
        (pl.col("_close_adj") / pl.col("_close_adj").shift(21).over("ticker") - 1.0).alias("_ret_21d"),
        pl.coalesce(
            [
                pl.col("turnover").cast(pl.Float64) if has_turn else pl.lit(None, dtype=pl.Float64),
                (
                    pl.when(pl.col("_fcap") > 0)
                    .then(pl.col("amount").cast(pl.Float64) / pl.col("_fcap"))
                    .otherwise(None)
                    if has_amt
                    else pl.lit(None, dtype=pl.Float64)
                ),
            ]
        ).alias("_turn"),
    ).with_columns(
        pl.when(pl.col("amount").cast(pl.Float64) > 0)
        .then(pl.col("_ret").abs() / pl.col("amount").cast(pl.Float64))
        .otherwise(None)
        .alias("_illiq")
        if has_amt
        else pl.lit(None, dtype=pl.Float64).alias("_illiq"),
    )

    if index_bars is not None:
        lf_idx = (
            _to_polars_daily(index_bars)
            .filter(pl.col("ticker") == benchmark_ticker)
            .sort("date")
            .with_columns(
                (pl.col("close").cast(pl.Float64) / pl.col("close").cast(pl.Float64).shift(1) - 1.0).alias("_mkt_ret"),
                (pl.col("close").cast(pl.Float64) / pl.col("close").cast(pl.Float64).shift(21) - 1.0).alias("_mkt_ret_21d"),
            )
            .select(["date", "_mkt_ret", "_mkt_ret_21d"])
        )
        lf_bars = lf_bars.join(lf_idx, on="date", how="left")
    else:
        lf_bars = lf_bars.with_columns(
            pl.lit(0.0, dtype=pl.Float64).alias("_mkt_ret"),
            pl.lit(0.0, dtype=pl.Float64).alias("_mkt_ret_21d"),
        )

    lf_bars = lf_bars.with_columns(
        (pl.col("_ret") * pl.col("_mkt_ret")).alias("_xy"),
        (pl.col("_mkt_ret") * pl.col("_mkt_ret")).alias("_xx"),
        pl.when(pl.col("_mkt_ret") < 0).then(pl.col("_ret")).otherwise(None).alias("_ret_dn"),
        pl.when(pl.col("_mkt_ret") < 0).then(pl.col("_mkt_ret")).otherwise(None).alias("_mkt_dn"),
        pl.when(pl.col("_mkt_ret") < 0).then(pl.col("_ret") * pl.col("_mkt_ret")).otherwise(None).alias("_xy_dn"),
        pl.when(pl.col("_mkt_ret") < 0).then(pl.col("_mkt_ret") * pl.col("_mkt_ret")).otherwise(None).alias("_xx_dn"),
    ).with_columns(
        # 120d Beta & Downside Beta
        (
            pl.col("_xy").rolling_mean(120, min_samples=60).over("ticker")
            - pl.col("_ret").rolling_mean(120, min_samples=60).over("ticker")
            * pl.col("_mkt_ret").rolling_mean(120, min_samples=60).over("ticker")
        ).alias("_cov_120"),
        (
            pl.col("_xx").rolling_mean(120, min_samples=60).over("ticker")
            - pl.col("_mkt_ret").rolling_mean(120, min_samples=60).over("ticker").pow(2)
        ).alias("_var_120"),
        (
            pl.col("_xy_dn").rolling_mean(120, min_samples=20).over("ticker")
            - pl.col("_ret_dn").rolling_mean(120, min_samples=20).over("ticker")
            * pl.col("_mkt_dn").rolling_mean(120, min_samples=20).over("ticker")
        ).alias("_cov_dn_120"),
        (
            pl.col("_xx_dn").rolling_mean(120, min_samples=20).over("ticker")
            - pl.col("_mkt_dn").rolling_mean(120, min_samples=20).over("ticker").pow(2)
        ).alias("_var_dn_120"),
    ).with_columns(
        pl.when(pl.col("_var_120") > 1e-12)
        .then(pl.col("_cov_120") / pl.col("_var_120"))
        .otherwise(None)
        .alias("beta_120d"),
        pl.when(pl.col("_var_dn_120") > 1e-12)
        .then(pl.col("_cov_dn_120") / pl.col("_var_dn_120"))
        .otherwise(None)
        .alias("downside_beta_120d"),
    ).with_columns(
        (pl.col("_ret") - pl.col("beta_120d") * pl.col("_mkt_ret")).alias("_resid"),
        pl.col("_close_adj").rolling_max(252, min_samples=60).over("ticker").alias("_max_252"),
        pl.col("_turn").rolling_mean(60, min_samples=20).over("ticker").alias("turnover_60d_mean"),
        pl.col("_turn").rolling_std(60, min_samples=20).over("ticker").alias("_turn_std_60"),
        pl.col("_illiq").rolling_mean(60, min_samples=20).over("ticker").alias("_illiq_mean_60"),
        pl.col("_illiq").rolling_std(60, min_samples=20).over("ticker").alias("_illiq_std_60"),
    ).with_columns(
        pl.when(pl.col("_close_adj").shift(273).over("ticker") > 0)
        .then(pl.col("_close_adj").shift(21).over("ticker") / pl.col("_close_adj").shift(273).over("ticker") - 1.0)
        .otherwise(None)
        .alias("momentum_12m_skip"),
        pl.when(pl.col("_max_252") > 0)
        .then(pl.col("_close_adj") / pl.col("_max_252"))
        .otherwise(None)
        .alias("max_price_52w_ratio"),
        (pl.col("_ret_21d") - pl.col("_mkt_ret_21d")).alias("monthly_excess_reversal"),
        pl.col("_resid").rolling_std(60, min_samples=20).over("ticker").alias("idio_vol_60d"),
        pl.col("_ret").rolling_quantile(0.05, interpolation="linear", window_size=60, min_samples=20).over("ticker").alias("cvar_60d"),
        pl.when(pl.col("turnover_60d_mean") > 1e-12)
        .then(pl.col("_turn_std_60") / pl.col("turnover_60d_mean"))
        .otherwise(None)
        .alias("turnover_cv_60d"),
        pl.when(pl.col("_illiq_mean_60") > 1e-18)
        .then(pl.col("_illiq_std_60") / pl.col("_illiq_mean_60"))
        .otherwise(None)
        .alias("cv_illiq_60d"),
    ).select([
        "date",
        "ticker",
        "momentum_12m_skip",
        "max_price_52w_ratio",
        "monthly_excess_reversal",
        "beta_120d",
        "downside_beta_120d",
        "idio_vol_60d",
        "cvar_60d",
        "turnover_60d_mean",
        "turnover_cv_60d",
        "cv_illiq_60d",
    ])

    lf_fund = (
        lf_fund_raw
        .with_columns(
            pl.when(pl.col("ps_ttm").cast(pl.Float64) > 0)
            .then(1.0 / pl.col("ps_ttm").cast(pl.Float64))
            .otherwise(None)
            .alias("sp_ttm"),
            pl.when(pl.col("pe_lyr").cast(pl.Float64) > 0)
            .then(1.0 / pl.col("pe_lyr").cast(pl.Float64))
            .otherwise(None)
            .alias("ep_lyr"),
            pl.when(pl.col("pe_ttm").cast(pl.Float64) > 0)
            .then(1.0 / pl.col("pe_ttm").cast(pl.Float64))
            .otherwise(None)
            .alias("_ep_ttm"),
            pl.when(pl.col("pb").cast(pl.Float64) > 0)
            .then(1.0 / pl.col("pb").cast(pl.Float64))
            .otherwise(None)
            .alias("_bp_ratio"),
            pl.when(pl.col("float_market_cap").cast(pl.Float64) > 0)
            .then(pl.col("float_market_cap").cast(pl.Float64).log())
            .otherwise(None)
            .alias("ln_float_mcap"),
        )
        .with_columns(
            (pl.col("_ep_ttm") - pl.col("ep_lyr")).alias("ep_ttm_lyr_diff"),
            (pl.col("_ep_ttm") - pl.col("_ep_ttm").shift(60).over("ticker")).alias("ep_change_60d"),
            (pl.col("_bp_ratio") - pl.col("_bp_ratio").shift(60).over("ticker")).alias("bp_change_60d"),
        )
        .select([
            "date",
            "ticker",
            "sp_ttm",
            "ep_lyr",
            "ep_ttm_lyr_diff",
            "ep_change_60d",
            "bp_change_60d",
            "ln_float_mcap",
        ])
    )

    return lf_bars.join(lf_fund, on=["date", "ticker"], how="left").select(
        ["date", "ticker", *AMQI_SLOW_FACTOR_NAMES]
    )


def _make_amqi_factor_cls(
    factor_name: str, desc: str, deps: list[str]
) -> type[Factor]:
    cls_name = "".join(part.capitalize() for part in factor_name.split("_"))

    def _depends_on(self: Factor) -> list[str]:
        return list(deps)

    def _compute(self: Factor, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        bars = data.get("cn_stock_bars_daily", pd.DataFrame(columns=["date", "ticker", "close"]))
        fund = data.get("cn_stock_fundamental", pd.DataFrame(columns=["date", "ticker", "ps_ttm", "pe_lyr", "pe_ttm", "pb", "float_market_cap"]))
        idx = data.get("cn_stock_index_bars_daily")
        if bars.empty and fund.empty:
            return pd.DataFrame(columns=["date", "ticker", self.name])
        if bars.empty:
            bars = fund[["date" if "date" in fund else "trade_date", "ticker"]].copy()
            bars["close"] = np.nan
        if fund.empty:
            fund = bars[["date" if "date" in bars else "trade_date", "ticker"]].copy()
            for c in ("ps_ttm", "pe_lyr", "pe_ttm", "pb", "float_market_cap"):
                fund[c] = np.nan
        panel = compute_amqi_slow_factors_polars(bars, fund, idx).select(
            ["date", "ticker", self.name]
        ).collect()
        out = panel.to_pandas()
        out["date"] = pd.to_datetime(out["date"])
        return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)

    return type(
        cls_name,
        (Factor,),
        {
            "name": factor_name,
            "description": desc,
            "category": "cross_section",
            "frequency": "daily",
            "asset_types": ("equity",),
            "version": "1.0",
            "depends_on": _depends_on,
            "compute": _compute,
            "__module__": __name__,
        },
    )


_FUND_DEPS = ["cn_stock_fundamental"]
_BAR_DEPS = ["cn_stock_bars_daily", "cn_stock_index_bars_daily"]

_AMQI_SPECS: Sequence[tuple[str, str, list[str]]] = (
    ("sp_ttm", "Sales-to-price ratio (1 / positive ps_ttm)", _FUND_DEPS),
    ("ep_lyr", "Static earnings yield (1 / positive pe_lyr)", _FUND_DEPS),
    ("ep_ttm_lyr_diff", "TTM minus LYR earnings yield acceleration", _FUND_DEPS),
    ("ep_change_60d", "60-day change in earnings-to-price ratio", _FUND_DEPS),
    ("bp_change_60d", "60-day change in book-to-price ratio", _FUND_DEPS),
    ("ln_float_mcap", "Natural log of free-float market capitalization", _FUND_DEPS),
    ("momentum_12m_skip", "12-month momentum skipping recent 1 month [t-273, t-21]", _BAR_DEPS),
    ("max_price_52w_ratio", "Ratio of adjusted close to 52-week rolling high", _BAR_DEPS),
    ("monthly_excess_reversal", "21-day stock return minus CSI 300 21-day return", _BAR_DEPS),
    ("beta_120d", "120-day rolling OLS beta vs CSI 300", _BAR_DEPS),
    ("downside_beta_120d", "120-day downside market beta (r_m < 0)", _BAR_DEPS),
    ("idio_vol_60d", "60-day idiosyncratic volatility relative to CSI 300", _BAR_DEPS),
    ("cvar_60d", "60-day 5% left-tail return quantile proxy", _BAR_DEPS),
    ("turnover_60d_mean", "60-day rolling mean daily turnover", ["cn_stock_bars_daily"]),
    ("turnover_cv_60d", "60-day turnover coefficient of variation (std/mean)", ["cn_stock_bars_daily"]),
    ("cv_illiq_60d", "60-day Amihud illiquidity coefficient of variation", ["cn_stock_bars_daily"]),
)

for _fname, _fdesc, _fdeps in _AMQI_SPECS:
    globals()["".join(p.capitalize() for p in _fname.split("_"))] = _make_amqi_factor_cls(
        _fname, _fdesc, _fdeps
    )

__all__ = [
    "AMQI_SLOW_FACTOR_NAMES",
    "compute_amqi_slow_factors_polars",
    *["".join(p.capitalize() for p in n.split("_")) for n, _, _ in _AMQI_SPECS],
]
