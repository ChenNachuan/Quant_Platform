"""Intraday A-share factors derived from minute bars."""

from __future__ import annotations

import numpy as np
import pandas as pd

from research.factor.interface import Factor


def _empty(name: str) -> pd.DataFrame:
    return pd.DataFrame(columns=["date", "ticker", name])


def _minute_work(data: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Return minute bars with a uniform date key and deterministic time order."""
    bars = data["cn_stock_bars_minute"]
    if bars.empty:
        return bars.copy()
    date_col = "trade_date" if "trade_date" in bars.columns else "date"
    work = bars.copy()
    if date_col != "date":
        work = work.rename(columns={date_col: "date"})
    work["_time"] = pd.to_datetime(work["datetime"], errors="coerce")
    return work.sort_values(["ticker", "date", "_time"], kind="mergesort").reset_index(
        drop=True
    )


def _output(work: pd.DataFrame, value: pd.Series, name: str) -> pd.DataFrame:
    out = pd.DataFrame(
        {
            "date": work["date"].to_numpy(),
            "ticker": work["ticker"].to_numpy(),
            name: value.to_numpy(dtype="float64"),
        }
    )
    return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)


def _daily_ohlc(work: pd.DataFrame) -> pd.DataFrame:
    return (
        work.groupby(["date", "ticker"], sort=False, as_index=False)
        .agg(
            open=("open", "first"),
            high=("high", "max"),
            low=("low", "min"),
            close=("close", "last"),
        )
        .sort_values(["date", "ticker"], kind="mergesort")
        .reset_index(drop=True)
    )


class ClosePosition(Factor):
    """Position of the daily minute-bar close within that day's range."""

    name = "close_position"
    description = "Minute-aggregated daily close position within high-low range"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_minute"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _minute_work(data)
        if work.empty:
            return _empty(self.name)
        daily = _daily_ohlc(work)
        high = pd.to_numeric(daily["high"], errors="coerce")
        low = pd.to_numeric(daily["low"], errors="coerce")
        close = pd.to_numeric(daily["close"], errors="coerce")
        denominator = high - low
        value = pd.Series(np.nan, index=daily.index, dtype="float64")
        valid = denominator.ne(0) & np.isfinite(denominator) & np.isfinite(close)
        value.loc[valid] = (close.loc[valid] - low.loc[valid]) / denominator.loc[valid]
        return _output(daily, value, self.name)


class CloseVsVwap(Factor):
    """Minute-aggregated daily close relative to intraday VWAP."""

    name = "close_vs_vwap"
    description = "Minute-aggregated daily close divided by VWAP minus one"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_minute"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _minute_work(data)
        if work.empty:
            return _empty(self.name)
        daily = _daily_ohlc(work)
        totals = (
            work.groupby(["date", "ticker"], sort=False, as_index=False)
            .agg(amount=("amount", "sum"), volume=("volume", "sum"))
            .merge(
                daily[["date", "ticker", "close"]], on=["date", "ticker"], how="left"
            )
        )
        amount = pd.to_numeric(totals["amount"], errors="coerce")
        volume = pd.to_numeric(totals["volume"], errors="coerce")
        close = pd.to_numeric(totals["close"], errors="coerce")
        value = pd.Series(np.nan, index=totals.index, dtype="float64")
        valid = volume.gt(0) & np.isfinite(amount) & np.isfinite(close)
        vwap = amount.loc[valid] / volume.loc[valid]
        valid_vwap = vwap.gt(0) & np.isfinite(vwap)
        value.loc[vwap.index[valid_vwap]] = (
            close.loc[vwap.index[valid_vwap]] / vwap.loc[valid_vwap] - 1.0
        )
        return _output(totals, value, self.name)


def _minute_returns(work: pd.DataFrame) -> pd.Series:
    close = pd.to_numeric(work["close"], errors="coerce")
    previous = close.groupby([work["date"], work["ticker"]], sort=False).shift(1)
    returns = pd.Series(np.nan, index=work.index, dtype="float64")
    valid = previous.gt(0) & np.isfinite(close) & np.isfinite(previous)
    returns.loc[valid] = close.loc[valid] / previous.loc[valid] - 1.0
    return returns


class RealizedVol(Factor):
    """Square-root realized variance from consecutive minute closes."""

    name = "realized_vol"
    description = "Square root of summed intraday minute return squares"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_minute"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _minute_work(data)
        if work.empty:
            return _empty(self.name)
        returns = _minute_returns(work)
        squared = returns.pow(2)
        value = (
            squared.groupby([work["date"], work["ticker"]], sort=False)
            .sum(min_count=1)
            .pow(0.5)
        )
        daily = value.rename(self.name).reset_index()
        return daily.sort_values(["date", "ticker"], kind="mergesort").reset_index(
            drop=True
        )


class RealizedSkew(Factor):
    """Third standardized central moment of intraday minute returns."""

    name = "realized_skew"
    description = "Third standardized moment of intraday minute returns"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_minute"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _minute_work(data)
        if work.empty:
            return _empty(self.name)
        work = work.assign(_return=_minute_returns(work))

        def standardized_third_moment(values: pd.Series) -> float:
            values = values.dropna().to_numpy(dtype="float64")
            if len(values) < 2:
                return np.nan
            centered = values - values.mean()
            variance = np.mean(centered**2)
            if not np.isfinite(variance) or variance <= 0:
                return np.nan
            return float(np.mean(centered**3) / variance**1.5)

        value = work.groupby(["date", "ticker"], sort=False)["_return"].apply(
            standardized_third_moment
        )
        return (
            value.rename(self.name)
            .reset_index()
            .sort_values(["date", "ticker"], kind="mergesort")
            .reset_index(drop=True)
        )


class IntradayMomentum(Factor):
    """Late-session 30-minute return less opening 30-minute return."""

    name = "intraday_momentum"
    description = "14:30-15:00 return minus 09:30-10:00 return"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_minute"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _minute_work(data)
        if work.empty:
            return _empty(self.name)
        work["_clock"] = work["_time"].dt.time
        early = work.loc[
            (work["_clock"] >= pd.Timestamp("09:30").time())
            & (work["_clock"] <= pd.Timestamp("10:00").time())
        ]
        late = work.loc[
            (work["_clock"] >= pd.Timestamp("14:30").time())
            & (work["_clock"] <= pd.Timestamp("15:00").time())
        ]

        keys = ["date", "ticker"]
        early_prices = early.groupby(keys, sort=False)["close"].agg(["first", "last"])
        late_prices = late.groupby(keys, sort=False)["close"].agg(["first", "last"])
        value = pd.Series(
            np.nan, index=work.groupby(keys, sort=False).size().index, dtype="float64"
        )
        common = value.index.intersection(early_prices.index).intersection(
            late_prices.index
        )
        if len(common):
            e0 = pd.to_numeric(early_prices.loc[common, "first"], errors="coerce")
            e1 = pd.to_numeric(early_prices.loc[common, "last"], errors="coerce")
            l0 = pd.to_numeric(late_prices.loc[common, "first"], errors="coerce")
            l1 = pd.to_numeric(late_prices.loc[common, "last"], errors="coerce")
            valid = e0.gt(0) & l0.gt(0) & np.isfinite(e1) & np.isfinite(l1)
            value.loc[common[valid]] = (l1.loc[valid] / l0.loc[valid] - 1.0) - (
                e1.loc[valid] / e0.loc[valid] - 1.0
            )
        return (
            value.rename(self.name)
            .reset_index()
            .sort_values(["date", "ticker"], kind="mergesort")
            .reset_index(drop=True)
        )


class AmihudIntraday(Factor):
    """Mean absolute return per traded amount across positive-amount minute bars."""

    name = "amihud_intraday"
    description = "Mean intraday absolute return divided by positive minute amount"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_minute"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        work = _minute_work(data)
        if work.empty:
            return _empty(self.name)
        returns = _minute_returns(work)
        amount = pd.to_numeric(work["amount"], errors="coerce")
        ratio = pd.Series(np.nan, index=work.index, dtype="float64")
        valid = amount.gt(0) & returns.notna()
        ratio.loc[valid] = returns.loc[valid].abs() / amount.loc[valid]
        value = ratio.groupby([work["date"], work["ticker"]], sort=False).mean()
        return (
            value.rename(self.name)
            .reset_index()
            .sort_values(["date", "ticker"], kind="mergesort")
            .reset_index(drop=True)
        )
