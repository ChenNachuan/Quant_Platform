#!/usr/bin/env python3
"""使用 Polars 流式计算并落盘 16 维 AMQI 低换手慢/中频因子（2018–2026）。"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import pandas as pd
import polars as pl

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.config import get_data_root  # noqa: E402
from factor_library.stock import amqi_slow as _amqi  # noqa: E402
from factor_library.stock.amqi_slow import (  # noqa: E402
    AMQI_SLOW_FACTOR_NAMES,
    compute_amqi_slow_factors_polars,
)
from research.factor.storage import save_factor_full  # noqa: E402

_FACTORS_BY_NAME = {
    cls().name: cls()
    for cls in (
        getattr(_amqi, "".join(p.capitalize() for p in n.split("_")))
        for n in AMQI_SLOW_FACTOR_NAMES
    )
}


def _clean_parquets(directory: Path) -> list[Path]:
    if not directory.exists():
        return []
    return [
        p for p in sorted(directory.glob("*.parquet")) if not p.name.startswith("._")
    ]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build 16 AMQI slow factors with Polars."
    )
    parser.add_argument("--start", default="2018-01-01")
    parser.add_argument("--end", default="2026-11-27")
    parser.add_argument(
        "--only",
        nargs="*",
        default=None,
        help="Optional subset of factor names to save",
    )
    args = parser.parse_args()

    t0 = time.perf_counter()
    data_root = get_data_root()
    bar_files = _clean_parquets(data_root / "asset" / "cn_stock_bars_daily")
    fund_files = _clean_parquets(data_root / "asset" / "cn_stock_fundamental")
    idx_files = _clean_parquets(data_root / "asset" / "cn_stock_index_bars_daily")
    if not bar_files or not fund_files:
        raise FileNotFoundError(
            "cn_stock_bars_daily or cn_stock_fundamental parquet files missing"
        )

    lf_bars = pl.scan_parquet(bar_files).select(
        ["ticker", "trade_date", "close", "amount", "adjfactor", "turnover"]
    )
    lf_fund = pl.scan_parquet(fund_files).select(
        ["ticker", "trade_date", "ps_ttm", "pe_lyr", "pe_ttm", "pb", "float_market_cap"]
    )
    lf_idx = (
        pl.scan_parquet(idx_files).select(["ticker", "trade_date", "close"])
        if idx_files
        else None
    )

    start_dt = pl.lit(args.start).str.to_date("%Y-%m-%d")
    end_dt = pl.lit(args.end).str.to_date("%Y-%m-%d")

    panel_pl = (
        compute_amqi_slow_factors_polars(lf_bars, lf_fund, lf_idx)
        .filter((pl.col("date") >= start_dt) & (pl.col("date") <= end_dt))
        .collect(engine="streaming")
    )
    print(
        f"Computed AMQI slow panel {panel_pl.shape} in {time.perf_counter() - t0:.1f}s",
        flush=True,
    )

    pdf = panel_pl.to_pandas()
    pdf["date"] = pd.to_datetime(pdf["date"])
    pdf = pdf.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)

    target_names = tuple(args.only) if args.only else AMQI_SLOW_FACTOR_NAMES
    for name in target_names:
        factor_df = pdf[["date", "ticker", name]].copy()
        save_factor_full(_FACTORS_BY_NAME[name], factor_df)
        non_null = factor_df[name].notna().mean()
        print(
            f"Saved {name}: {len(factor_df):,} rows (non-null {non_null:.2%})",
            flush=True,
        )

    print(f"All 16 AMQI slow factors saved in {time.perf_counter() - t0:.1f}s")


if __name__ == "__main__":
    main()
