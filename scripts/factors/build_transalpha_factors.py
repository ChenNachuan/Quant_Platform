#!/usr/bin/env python3
"""Polars 流式构建 TransAlpha 18 个起步因子并落盘至 ``$QUANT_DATA_ROOT/factors/daily/``。

针对体量较大的分钟线（3,600+ 天）与 L2 订单流（~4 GB/天）表，使用 ``polars.scan_parquet``
配合 ``collect(engine="streaming")`` 按日分块聚合，保持恒定低内存开销。
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence

import polars as pl
import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.config import get_data_root  # noqa: E402
from factor_library.stock import (  # noqa: E402
    BP,
    EP,
    OFI,
    ROE,
    AmihudDaily,
    AmihudIntraday,
    ClosePosition,
    CloseVsVwap,
    IntradayMomentum,
    LnMarketCap,
    Momentum60D,
    RealizedSkew,
    RealizedVol,
    Reversal5D,
    TradeImbalance,
    Turnover20D,
    Volatility20D,
    VolumeRatio,
)
from research.factor.storage import save_factor_full  # noqa: E402

_FACTORS_BY_NAME = {
    cls().name: cls()
    for cls in (
        ClosePosition,
        CloseVsVwap,
        RealizedVol,
        RealizedSkew,
        IntradayMomentum,
        AmihudIntraday,
        OFI,
        TradeImbalance,
        Reversal5D,
        Momentum60D,
        Volatility20D,
        Turnover20D,
        AmihudDaily,
        VolumeRatio,
        EP,
        BP,
        LnMarketCap,
        ROE,
    )
}

from data.orderflow_constants import (  # noqa: E402
    AFTERNOON_END_NS as _AFTERNOON_END_NS,
    AFTERNOON_START_NS as _AFTERNOON_START_NS,
    EVENT_EXECUTE,
    MORNING_END_NS as _MORNING_END_NS,
    MORNING_START_NS as _MORNING_START_NS,
)


def _list_dated_parquets(directory: Path, start: str, end: str) -> list[Path]:
    if not directory.exists():
        return []
    out: list[Path] = []
    for p in sorted(directory.glob("*.parquet")):
        stem = p.stem
        if len(stem) == 10 and start <= stem <= end:
            out.append(p)
    return out


def compute_minute_factors_streaming(
    data_root: Path, start: str, end: str
) -> dict[str, pd.DataFrame]:
    """使用 Polars 流式聚合分钟线为 6 个日频因子。"""
    files = _list_dated_parquets(
        data_root / "asset" / "cn_stock_bars_minute", start, end
    )
    names = (
        "close_position",
        "close_vs_vwap",
        "realized_vol",
        "realized_skew",
        "intraday_momentum",
        "amihud_intraday",
    )
    chunks: dict[str, list[pd.DataFrame]] = {n: [] for n in names}
    for path in files:
        lf = (
            pl.scan_parquet(path)
            .sort(["ticker", "datetime"])
            .with_columns(
                pl.col("datetime").dt.hour().cast(pl.Int32).alias("_hour"),
                pl.col("datetime").dt.minute().cast(pl.Int32).alias("_minute"),
                (pl.col("close") / pl.col("close").shift(1).over("ticker") - 1.0).alias(
                    "_ret"
                ),
            )
            .with_columns(
                (pl.col("_hour") * 100 + pl.col("_minute")).alias("_hhmm"),
                pl.when(pl.col("amount") > 0)
                .then(pl.col("_ret").abs() / pl.col("amount"))
                .otherwise(None)
                .alias("_illiq"),
            )
        )
        agg = (
            lf.group_by(["trade_date", "ticker"])
            .agg(
                pl.col("high").max().alias("_high"),
                pl.col("low").min().alias("_low"),
                pl.col("close").last().alias("_close"),
                pl.col("amount").sum().alias("_amt"),
                pl.col("volume").sum().alias("_vol"),
                pl.col("_ret").pow(2).sum().sqrt().alias("realized_vol"),
                pl.col("_ret").skew().alias("realized_skew"),
                pl.col("_illiq").mean().alias("amihud_intraday"),
                pl.col("open")
                .filter(pl.col("_hhmm") <= 1000)
                .first()
                .alias("_open_30m_start"),
                pl.col("close")
                .filter(pl.col("_hhmm") <= 1000)
                .last()
                .alias("_close_30m_start"),
                pl.col("open")
                .filter(pl.col("_hhmm") >= 1430)
                .first()
                .alias("_open_30m_end"),
                pl.col("close")
                .filter(pl.col("_hhmm") >= 1430)
                .last()
                .alias("_close_30m_end"),
            )
            .with_columns(
                pl.when(pl.col("_high") > pl.col("_low"))
                .then(
                    (pl.col("_close") - pl.col("_low"))
                    / (pl.col("_high") - pl.col("_low"))
                )
                .otherwise(None)
                .alias("close_position"),
                pl.when((pl.col("_vol") > 0) & (pl.col("_amt") > 0))
                .then(pl.col("_close") / (pl.col("_amt") / pl.col("_vol")) - 1.0)
                .otherwise(None)
                .alias("close_vs_vwap"),
                pl.when((pl.col("_open_30m_end") > 0) & (pl.col("_open_30m_start") > 0))
                .then(
                    (pl.col("_close_30m_end") / pl.col("_open_30m_end") - 1.0)
                    - (pl.col("_close_30m_start") / pl.col("_open_30m_start") - 1.0)
                )
                .otherwise(None)
                .alias("intraday_momentum"),
            )
            .select(["trade_date", "ticker", *names])
            .rename({"trade_date": "date"})
            .collect(engine="streaming")
        )
        pdf = agg.to_pandas()
        for n in names:
            chunks[n].append(pdf[["date", "ticker", n]])
    return {
        n: (
            pd.concat(parts, ignore_index=True)
            if parts
            else pd.DataFrame(columns=["date", "ticker", n])
        )
        for n, parts in chunks.items()
    }


def compute_orderflow_factors_streaming(
    data_root: Path, start: str, end: str
) -> dict[str, pd.DataFrame]:
    """使用 Polars 流式聚合 L2 快照与逐笔事件为 OFI 与 TradeImbalance。"""
    snap_files = _list_dated_parquets(
        data_root / "asset" / "cn_stock_orderflow_snapshots", start, end
    )
    event_files = _list_dated_parquets(
        data_root / "asset" / "cn_stock_orderflow_events", start, end
    )

    ofi_parts: list[pd.DataFrame] = []
    for path in snap_files:
        lf = (
            pl.scan_parquet(path)
            .filter(
                (
                    (pl.col("timestamp") >= _MORNING_START_NS)
                    & (pl.col("timestamp") <= _MORNING_END_NS)
                )
                | (
                    (pl.col("timestamp") >= _AFTERNOON_START_NS)
                    & (pl.col("timestamp") <= _AFTERNOON_END_NS)
                )
            )
            .sort(["ticker", "timestamp"])
            .with_columns(
                pl.col("bid_price_1").shift(1).over("ticker").alias("_pbp"),
                pl.col("bid_volume_1").shift(1).over("ticker").alias("_pbv"),
                pl.col("ask_price_1").shift(1).over("ticker").alias("_pap"),
                pl.col("ask_volume_1").shift(1).over("ticker").alias("_pav"),
            )
            .with_columns(
                (
                    (
                        pl.when(pl.col("bid_price_1") >= pl.col("_pbp"))
                        .then(pl.col("bid_volume_1").cast(pl.Float64))
                        .otherwise(0.0)
                        - pl.when(pl.col("bid_price_1") <= pl.col("_pbp"))
                        .then(pl.col("_pbv").cast(pl.Float64))
                        .otherwise(0.0)
                    )
                    - (
                        pl.when(pl.col("ask_price_1") <= pl.col("_pap"))
                        .then(pl.col("ask_volume_1").cast(pl.Float64))
                        .otherwise(0.0)
                        - pl.when(pl.col("ask_price_1") >= pl.col("_pap"))
                        .then(pl.col("_pav").cast(pl.Float64))
                        .otherwise(0.0)
                    )
                ).alias("_ofi_step")
            )
            .group_by(["trade_date", "ticker"])
            .agg(pl.col("_ofi_step").sum().alias("ofi_daily"))
            .rename({"trade_date": "date"})
            .collect(engine="streaming")
        )
        ofi_parts.append(lf.to_pandas())

    ti_parts: list[pd.DataFrame] = []
    for path in event_files:
        lf = (
            pl.scan_parquet(path)
            .filter(pl.col("event_type") == EVENT_EXECUTE)
            .filter(
                (
                    (pl.col("timestamp") >= _MORNING_START_NS)
                    & (pl.col("timestamp") <= _MORNING_END_NS)
                )
                | (
                    (pl.col("timestamp") >= _AFTERNOON_START_NS)
                    & (pl.col("timestamp") <= _AFTERNOON_END_NS)
                )
            )
            .group_by(["trade_date", "ticker"])
            .agg(
                pl.col("volume")
                .filter(pl.col("side") == 1)
                .sum()
                .cast(pl.Float64)
                .alias("_buy"),
                pl.col("volume")
                .filter(pl.col("side") == -1)
                .sum()
                .cast(pl.Float64)
                .alias("_sell"),
                pl.col("volume").sum().cast(pl.Float64).alias("_tot"),
            )
            .with_columns(
                pl.when(pl.col("_tot") > 0)
                .then(
                    (pl.col("_buy").fill_null(0.0) - pl.col("_sell").fill_null(0.0))
                    / pl.col("_tot")
                )
                .otherwise(None)
                .alias("trade_imbalance_daily")
            )
            .select(["trade_date", "ticker", "trade_imbalance_daily"])
            .rename({"trade_date": "date"})
            .collect(engine="streaming")
        )
        ti_parts.append(lf.to_pandas())

    return {
        "ofi_daily": pd.concat(ofi_parts, ignore_index=True)
        if ofi_parts
        else pd.DataFrame(columns=["date", "ticker", "ofi_daily"]),
        "trade_imbalance_daily": pd.concat(ti_parts, ignore_index=True)
        if ti_parts
        else pd.DataFrame(columns=["date", "ticker", "trade_imbalance_daily"]),
    }


def compute_daily_and_fundamental_streaming(
    data_root: Path, start: str, end: str
) -> dict[str, pd.DataFrame]:
    """使用 Polars 流式计算 6 个日频量价与 4 个 PIT 基本面因子。"""
    daily_files = _list_dated_parquets(
        data_root / "asset" / "cn_stock_bars_daily", start, end
    )
    fund_files = sorted(
        (data_root / "asset" / "cn_stock_fundamental").glob("*.parquet")
    )
    out: dict[str, pd.DataFrame] = {}
    if daily_files:
        lf_daily = pl.scan_parquet(daily_files)
        if fund_files:
            lf_fcap = (
                pl.scan_parquet(fund_files)
                .select(["trade_date", "ticker", "float_market_cap"])
                .rename({"trade_date": "_f_date"})
            )
            lf_daily = lf_daily.join(
                lf_fcap,
                left_on=["trade_date", "ticker"],
                right_on=["_f_date", "ticker"],
                how="left",
            ).with_columns(
                pl.coalesce(
                    [
                        pl.col("turnover"),
                        pl.when(pl.col("float_market_cap") > 0)
                        .then(pl.col("amount") / pl.col("float_market_cap"))
                        .otherwise(None),
                    ]
                ).alias("_eff_turnover")
            )
        else:
            lf_daily = lf_daily.with_columns(pl.col("turnover").alias("_eff_turnover"))
        lf = (
            lf_daily.sort(["ticker", "trade_date"])
            .with_columns(
                (pl.col("close") * pl.col("adjfactor").fill_null(1.0)).alias(
                    "_adj_close"
                ),
            )
            .with_columns(
                (
                    pl.col("_adj_close") / pl.col("_adj_close").shift(1).over("ticker")
                    - 1.0
                ).alias("_ret"),
                -(
                    pl.col("_adj_close") / pl.col("_adj_close").shift(5).over("ticker")
                    - 1.0
                ).alias("reversal_5d"),
                (
                    pl.col("_adj_close") / pl.col("_adj_close").shift(60).over("ticker")
                    - 1.0
                ).alias("momentum_60d"),
                pl.col("_eff_turnover")
                .rolling_mean(20)
                .over("ticker")
                .alias("turnover_20d"),
                (
                    pl.col("volume")
                    / pl.col("volume").shift(1).rolling_mean(20).over("ticker")
                ).alias("volume_ratio"),
            )
            .with_columns(
                pl.col("_ret").rolling_std(20).over("ticker").alias("volatility_20d"),
                pl.when(pl.col("amount") > 0)
                .then(pl.col("_ret").abs() / pl.col("amount"))
                .otherwise(None)
                .rolling_mean(20)
                .over("ticker")
                .alias("amihud_daily"),
            )
            .rename({"trade_date": "date"})
            .select(
                [
                    "date",
                    "ticker",
                    "reversal_5d",
                    "momentum_60d",
                    "volatility_20d",
                    "turnover_20d",
                    "amihud_daily",
                    "volume_ratio",
                ]
            )
            .collect(engine="streaming")
        )
        pdf = lf.to_pandas()
        for n in (
            "reversal_5d",
            "momentum_60d",
            "volatility_20d",
            "turnover_20d",
            "amihud_daily",
            "volume_ratio",
        ):
            out[n] = pdf[["date", "ticker", n]]

    fund_files = sorted(
        (data_root / "asset" / "cn_stock_fundamental").glob("*.parquet")
    )
    if fund_files:
        lf_f = (
            pl.scan_parquet(fund_files)
            .filter(
                (pl.col("trade_date").cast(pl.Utf8) >= start)
                & (pl.col("trade_date").cast(pl.Utf8) <= end)
            )
            .with_columns(
                pl.when(pl.col("pe_ttm") > 0)
                .then(1.0 / pl.col("pe_ttm"))
                .otherwise(None)
                .alias("ep_ttm"),
                pl.when(pl.col("pb") > 0)
                .then(1.0 / pl.col("pb"))
                .otherwise(None)
                .alias("bp_ratio"),
                pl.when(pl.col("total_market_cap") > 0)
                .then(pl.col("total_market_cap").log())
                .otherwise(None)
                .alias("ln_market_cap"),
                pl.when((pl.col("pe_ttm") > 0) & (pl.col("pb") > 0))
                .then(pl.col("pb") / pl.col("pe_ttm"))
                .otherwise(None)
                .alias("roe_implied"),
            )
            .rename({"trade_date": "date"})
            .select(
                ["date", "ticker", "ep_ttm", "bp_ratio", "ln_market_cap", "roe_implied"]
            )
            .collect(engine="streaming")
        )
        pdf_f = lf_f.to_pandas()
        for n in ("ep_ttm", "bp_ratio", "ln_market_cap", "roe_implied"):
            out[n] = pdf_f[["date", "ticker", n]]
    return out


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Polars 流式计算并落盘 TransAlpha 18 个起步因子"
    )
    parser.add_argument("--start", default="2018-01-01")
    parser.add_argument("--end", default="2026-11-27")
    parser.add_argument(
        "--with-orderflow", action="store_true", help="同步聚合 L2 订单流因子"
    )
    args = parser.parse_args(argv)

    data_root = get_data_root()
    results: dict[str, pd.DataFrame] = {}
    results.update(
        compute_daily_and_fundamental_streaming(data_root, args.start, args.end)
    )
    results.update(compute_minute_factors_streaming(data_root, args.start, args.end))
    if args.with_orderflow:
        results.update(
            compute_orderflow_factors_streaming(data_root, args.start, args.end)
        )

    for name, df in results.items():
        if df.empty:
            print(f"[SKIP] {name}: empty")
            continue
        df = df.sort_values(["date", "ticker"]).reset_index(drop=True)
        factor_obj = _FACTORS_BY_NAME[name]
        save_factor_full(factor_obj, df)
        print(f"[OK] {name}: {len(df):,} rows saved", flush=True)


if __name__ == "__main__":
    main()
