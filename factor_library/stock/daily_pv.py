"""Daily price-volume A-share factors."""

from __future__ import annotations

import numpy as np
import pandas as pd

from research.factor.interface import Factor


def _empty(name: str) -> pd.DataFrame:
    return pd.DataFrame(columns=["date", "ticker", name])


def _daily_work(data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    bars = data["cn_stock_bars_daily"]
    if bars.empty:
        return bars.copy()
    work = (
        bars.sort_values(["ticker", "date"], kind="mergesort")
        .reset_index(drop=True)
        .copy()
    )
    close = pd.to_numeric(work["close"], errors="coerce")
    work["_price"] = close
    if "adjfactor" in work.columns:
        work["_price"] = close * pd.to_numeric(work["adjfactor"], errors="coerce")
    return work


def _returns(work: pd.DataFrame) -> pd.Series:
    price = work["_price"]
    previous = price.groupby(work["ticker"], sort=False).shift(1)
    result = pd.Series(np.nan, index=work.index, dtype="float64")
    valid = previous.gt(0) & np.isfinite(price) & np.isfinite(previous)
    result.loc[valid] = price.loc[valid] / previous.loc[valid] - 1.0
    return result


def _output(work: pd.DataFrame, value: pd.Series, name: str) -> pd.DataFrame:
    out = pd.DataFrame(
        {
            "date": work["date"].to_numpy(),
            "ticker": work["ticker"].to_numpy(),
            name: value.to_numpy(dtype="float64"),
        }
    )
    return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)


class Reversal5D(Factor):
    """Negative five-day adjusted-price return."""

    name = "reversal_5d"
    description = "Negative five-day adjusted-price return"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _daily_work(data)
        if work.empty:
            return _empty(self.name)
        price = work["_price"]
        previous = price.groupby(work["ticker"], sort=False).shift(5)
        value = pd.Series(np.nan, index=work.index, dtype="float64")
        valid = previous.gt(0) & np.isfinite(price) & np.isfinite(previous)
        value.loc[valid] = -(price.loc[valid] / previous.loc[valid] - 1.0)
        return _output(work, value, self.name)


class Momentum60D(Factor):
    """Sixty-day adjusted-price return."""

    name = "momentum_60d"
    description = "Sixty-day adjusted-price return"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _daily_work(data)
        if work.empty:
            return _empty(self.name)
        price = work["_price"]
        previous = price.groupby(work["ticker"], sort=False).shift(60)
        value = pd.Series(np.nan, index=work.index, dtype="float64")
        valid = previous.gt(0) & np.isfinite(price) & np.isfinite(previous)
        value.loc[valid] = price.loc[valid] / previous.loc[valid] - 1.0
        return _output(work, value, self.name)


class Volatility20D(Factor):
    """Twenty-day sample standard deviation of daily adjusted-price returns."""

    name = "volatility_20d"
    description = "Twenty-day rolling standard deviation of daily returns"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _daily_work(data)
        if work.empty:
            return _empty(self.name)
        value = (
            _returns(work)
            .groupby(work["ticker"], sort=False)
            .transform(lambda series: series.rolling(20).std())
        )
        return _output(work, value, self.name)


class Turnover20D(Factor):
    """Twenty-day trailing average turnover."""

    name = "turnover_20d"
    description = "Twenty-day rolling mean turnover"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _daily_work(data)
        if work.empty:
            return _empty(self.name)
        turnover = pd.to_numeric(work["turnover"], errors="coerce")
        value = turnover.groupby(work["ticker"], sort=False).transform(
            lambda series: series.rolling(20).mean()
        )
        return _output(work, value, self.name)


class AmihudDaily(Factor):
    """Twenty-day average daily Amihud illiquidity."""

    name = "amihud_daily"
    description = "Twenty-day rolling mean absolute return per positive daily amount"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _daily_work(data)
        if work.empty:
            return _empty(self.name)
        amount = pd.to_numeric(work["amount"], errors="coerce")
        daily_amihud = pd.Series(np.nan, index=work.index, dtype="float64")
        returns = _returns(work)
        valid = amount.gt(0) & returns.notna()
        daily_amihud.loc[valid] = returns.loc[valid].abs() / amount.loc[valid]
        value = daily_amihud.groupby(work["ticker"], sort=False).transform(
            lambda series: series.rolling(20).mean()
        )
        return _output(work, value, self.name)


class VolumeRatio(Factor):
    """Current volume relative to the preceding twenty trading days."""

    name = "volume_ratio"
    description = "Volume divided by prior twenty-day mean volume"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _daily_work(data)
        if work.empty:
            return _empty(self.name)
        volume = pd.to_numeric(work["volume"], errors="coerce")
        prior_mean = volume.groupby(work["ticker"], sort=False).transform(
            lambda series: series.shift(1).rolling(20).mean()
        )
        value = pd.Series(np.nan, index=work.index, dtype="float64")
        valid = prior_mean.gt(0) & np.isfinite(volume) & np.isfinite(prior_mean)
        value.loc[valid] = volume.loc[valid] / prior_mean.loc[valid]
        return _output(work, value, self.name)
