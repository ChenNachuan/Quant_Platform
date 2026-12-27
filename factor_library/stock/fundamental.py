"""Cross-sectional stock valuation and quality factors."""

from __future__ import annotations

import numpy as np
import pandas as pd

from research.factor.interface import Factor


def _empty(name: str) -> pd.DataFrame:
    return pd.DataFrame(columns=["date", "ticker", name])


def _fundamental_work(data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    frame = data["cn_stock_fundamental"]
    if frame.empty:
        return frame.copy()
    work = frame.copy()
    if "trade_date" in work.columns:
        work = work.rename(columns={"trade_date": "date"})
    return work


def _output(work: pd.DataFrame, value: pd.Series, name: str) -> pd.DataFrame:
    out = pd.DataFrame(
        {
            "date": work["date"].to_numpy(),
            "ticker": work["ticker"].to_numpy(),
            name: value.to_numpy(dtype="float64"),
        }
    )
    return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)


class EP(Factor):
    """Earnings yield calculated from positive trailing P/E."""

    name = "ep_ttm"
    description = "Earnings yield, one divided by positive trailing P/E"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _fundamental_work(data)
        if work.empty:
            return _empty(self.name)
        pe = pd.to_numeric(work["pe_ttm"], errors="coerce")
        value = pd.Series(np.nan, index=work.index, dtype="float64")
        value.loc[pe.gt(0)] = 1.0 / pe.loc[pe.gt(0)]
        return _output(work, value, self.name)


class BP(Factor):
    """Book-to-price ratio calculated from positive P/B."""

    name = "bp_ratio"
    description = "Book-to-price ratio, one divided by positive P/B"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _fundamental_work(data)
        if work.empty:
            return _empty(self.name)
        pb = pd.to_numeric(work["pb"], errors="coerce")
        value = pd.Series(np.nan, index=work.index, dtype="float64")
        value.loc[pb.gt(0)] = 1.0 / pb.loc[pb.gt(0)]
        return _output(work, value, self.name)


class LnMarketCap(Factor):
    """Natural logarithm of positive total market capitalization."""

    name = "ln_market_cap"
    description = "Natural logarithm of positive total market capitalization"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _fundamental_work(data)
        if work.empty:
            return _empty(self.name)
        market_cap = pd.to_numeric(work["total_market_cap"], errors="coerce")
        value = pd.Series(np.nan, index=work.index, dtype="float64")
        value.loc[market_cap.gt(0)] = np.log(market_cap.loc[market_cap.gt(0)])
        return _output(work, value, self.name)


class ROE(Factor):
    """Reported ROE, or the P/B to trailing P/E implied value when absent."""

    name = "roe_implied"
    description = "Reported ROE, falling back to P/B divided by positive trailing P/E"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _fundamental_work(data)
        if work.empty:
            return _empty(self.name)
        if "roe" in work.columns:
            value = pd.to_numeric(work["roe"], errors="coerce")
        else:
            pb = pd.to_numeric(work["pb"], errors="coerce")
            pe = pd.to_numeric(work["pe_ttm"], errors="coerce")
            value = pd.Series(np.nan, index=work.index, dtype="float64")
            valid = pb.gt(0) & pe.gt(0)
            value.loc[valid] = pb.loc[valid] / pe.loc[valid]
        return _output(work, value, self.name)
