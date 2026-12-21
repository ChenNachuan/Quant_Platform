"""Extended stock factor families: growth, quality/accruals, flows, and analyst consensus."""

from __future__ import annotations

import numpy as np
import pandas as pd

from research.factor.interface import Factor

EXTENDED_FAMILY_FACTOR_NAMES: tuple[str, ...] = (
    "revenue_yoy",
    "net_profit_yoy",
    "accruals_ratio",
    "northbound_hold_chg",
    "margin_balance_chg",
    "consensus_eps_chg",
)


def _normalize_keys(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return frame.copy()
    work = frame.copy()
    if "trade_date" in work.columns and "date" not in work.columns:
        work = work.rename(columns={"trade_date": "date"})
    if "ann_date" in work.columns and "date" not in work.columns:
        work = work.rename(columns={"ann_date": "date"})
    if "ts_code" in work.columns and "ticker" not in work.columns:
        work = work.rename(columns={"ts_code": "ticker"})
    work["date"] = pd.to_datetime(work["date"])
    return work.sort_values(["ticker", "date"], kind="mergesort")


def _empty(name: str) -> pd.DataFrame:
    return pd.DataFrame(columns=["date", "ticker", name])


def _output(work: pd.DataFrame, value: pd.Series, name: str) -> pd.DataFrame:
    out = pd.DataFrame(
        {
            "date": work["date"].to_numpy(),
            "ticker": work["ticker"].to_numpy(),
            name: pd.to_numeric(value, errors="coerce").to_numpy(dtype="float64"),
        }
    )
    return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)


class RevenueYoY(Factor):
    """Year-over-year operating revenue growth from income statements."""

    name = "revenue_yoy"
    description = "Operating revenue YoY growth rate"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental_income"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _normalize_keys(data["cn_stock_fundamental_income"])
        if work.empty:
            return _empty(self.name)
        rev = pd.to_numeric(work["revenue"], errors="coerce")
        prev = rev.groupby(work["ticker"], sort=False).shift(4)
        val = (rev - prev) / prev.abs().where(prev.abs() > 0)
        return _output(work, val, self.name)


class NetProfitYoY(Factor):
    """Year-over-year net profit growth from income statements."""

    name = "net_profit_yoy"
    description = "Net profit YoY growth rate"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental_income"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _normalize_keys(data["cn_stock_fundamental_income"])
        if work.empty:
            return _empty(self.name)
        np_col = pd.to_numeric(work["net_profit"], errors="coerce")
        prev = np_col.groupby(work["ticker"], sort=False).shift(4)
        val = (np_col - prev) / prev.abs().where(prev.abs() > 0)
        return _output(work, val, self.name)


class AccrualsRatio(Factor):
    """Earnings quality: (net_profit - operating_cashflow) / abs(revenue)."""

    name = "accruals_ratio"
    description = "Accruals scaled by revenue magnitude"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental_income", "cn_stock_fundamental_cashflow"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        inc = _normalize_keys(data["cn_stock_fundamental_income"])
        cf = _normalize_keys(data["cn_stock_fundamental_cashflow"])
        if inc.empty or cf.empty:
            return _empty(self.name)
        merged = inc[["date", "ticker", "net_profit", "revenue"]].merge(
            cf[["date", "ticker", "operating_cashflow"]],
            on=["date", "ticker"],
            how="inner",
        )
        if merged.empty:
            return _empty(self.name)
        np_v = pd.to_numeric(merged["net_profit"], errors="coerce")
        ocf_v = pd.to_numeric(merged["operating_cashflow"], errors="coerce")
        rev_v = pd.to_numeric(merged["revenue"], errors="coerce").abs()
        val = (np_v - ocf_v) / rev_v.where(rev_v > 0)
        return _output(merged, val, self.name)


class NorthboundHoldChg(Factor):
    """5-day change in northbound (Stock Connect) holding ratio."""

    name = "northbound_hold_chg"
    description = "5-day change in northbound Stock Connect holding ratio"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_hsgt_hold"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _normalize_keys(data["cn_stock_hsgt_hold"])
        if work.empty:
            return _empty(self.name)
        col = "ratio" if "ratio" in work.columns else "hold_ratio"
        ratio = pd.to_numeric(work[col], errors="coerce")
        val = ratio - ratio.groupby(work["ticker"], sort=False).shift(5)
        return _output(work, val, self.name)


class MarginBalanceChg(Factor):
    """5-day percentage change in margin financing balance."""

    name = "margin_balance_chg"
    description = "5-day relative change in margin financing balance"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_margin"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _normalize_keys(data["cn_stock_margin"])
        if work.empty:
            return _empty(self.name)
        col = "rzye" if "rzye" in work.columns else "margin_balance"
        bal = pd.to_numeric(work[col], errors="coerce")
        prev = bal.groupby(work["ticker"], sort=False).shift(5)
        val = (bal - prev) / prev.where(prev > 0)
        return _output(work, val, self.name)


class ConsensusEpsChg(Factor):
    """20-day revision in analyst consensus EPS forecast."""

    name = "consensus_eps_chg"
    description = "20-day relative revision in consensus EPS"
    category = "cross_section"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_fundamental_consensus"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _normalize_keys(data["cn_stock_fundamental_consensus"])
        if work.empty:
            return _empty(self.name)
        col = "eps_avg" if "eps_avg" in work.columns else "consensus_eps"
        eps = pd.to_numeric(work[col], errors="coerce")
        prev = eps.groupby(work["ticker"], sort=False).shift(20)
        val = (eps - prev) / prev.abs().where(prev.abs() > 1e-6)
        val = val.replace([np.inf, -np.inf], np.nan)
        return _output(work, val, self.name)
