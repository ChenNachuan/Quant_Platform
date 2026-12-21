"""Order-flow factors from normalized L2 snapshot and event tables."""

from __future__ import annotations

import numpy as np
import pandas as pd

from data.orderflow_constants import (
    AFTERNOON_END_MS as _AFTERNOON_END,
    AFTERNOON_START_MS as _AFTERNOON_START,
    EVENT_EXECUTE,
    MORNING_END_MS as _MORNING_END,
    MORNING_START_MS as _MORNING_START,
    NS_PER_MS as _MILLISECOND_NS,
)
from research.factor.interface import Factor


def _empty(name: str) -> pd.DataFrame:
    return pd.DataFrame(columns=["date", "ticker", name])


def _with_date(frame: pd.DataFrame) -> pd.DataFrame:
    work = frame.copy()
    if "trade_date" in work.columns:
        work = work.rename(columns={"trade_date": "date"})
    return work


def _trading_hours(timestamp: pd.Series) -> pd.Series:
    millis = pd.to_numeric(timestamp, errors="coerce") // _MILLISECOND_NS
    return ((millis >= _MORNING_START) & (millis <= _MORNING_END)) | (
        (millis >= _AFTERNOON_START) & (millis <= _AFTERNOON_END)
    )


class OFI(Factor):
    """Cont et al. (2014) best-quote order-flow imbalance over a trading day."""

    name = "ofi_daily"
    description = "Continuous-session summed Cont order-flow imbalance"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_orderflow_snapshots"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        snapshots = data["cn_stock_orderflow_snapshots"]
        if snapshots.empty:
            return _empty(self.name)
        work = _with_date(snapshots)
        work = work.sort_values(
            ["ticker", "date", "timestamp"], kind="mergesort"
        ).reset_index(drop=True)
        keys = [work["date"], work["ticker"]]
        bid_price = pd.to_numeric(work["bid_price_1"], errors="coerce")
        bid_volume = pd.to_numeric(work["bid_volume_1"], errors="coerce")
        ask_price = pd.to_numeric(work["ask_price_1"], errors="coerce")
        ask_volume = pd.to_numeric(work["ask_volume_1"], errors="coerce")
        prev_bid_price = bid_price.groupby(keys, sort=False).shift(1)
        prev_bid_volume = bid_volume.groupby(keys, sort=False).shift(1)
        prev_ask_price = ask_price.groupby(keys, sort=False).shift(1)
        prev_ask_volume = ask_volume.groupby(keys, sort=False).shift(1)
        valid = (
            bid_price.notna()
            & bid_volume.notna()
            & ask_price.notna()
            & ask_volume.notna()
            & prev_bid_price.notna()
            & prev_bid_volume.notna()
            & prev_ask_price.notna()
            & prev_ask_volume.notna()
        )
        imbalance = pd.Series(np.nan, index=work.index, dtype="float64")
        imbalance.loc[valid] = (
            (bid_price.loc[valid] >= prev_bid_price.loc[valid]).astype("float64")
            * bid_volume.loc[valid]
            - (bid_price.loc[valid] <= prev_bid_price.loc[valid]).astype("float64")
            * prev_bid_volume.loc[valid]
            - (ask_price.loc[valid] <= prev_ask_price.loc[valid]).astype("float64")
            * ask_volume.loc[valid]
            + (ask_price.loc[valid] >= prev_ask_price.loc[valid]).astype("float64")
            * prev_ask_volume.loc[valid]
        )
        imbalance = imbalance.where(_trading_hours(work["timestamp"]))
        work["_ofi"] = imbalance
        groups = work[["date", "ticker"]].drop_duplicates()
        values = work.groupby(["date", "ticker"], sort=False)["_ofi"].sum(min_count=1)
        out = groups.merge(
            values.rename(self.name).reset_index(), on=["date", "ticker"], how="left"
        )
        return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(
            drop=True
        )


class TradeImbalance(Factor):
    """Signed share-volume imbalance of execution events."""

    name = "trade_imbalance_daily"
    description = "Buy less sell execution volume divided by total execution volume"
    category = "time_series"
    frequency = "daily"
    asset_types = ("equity",)
    version = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_orderflow_events"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        events = data["cn_stock_orderflow_events"]
        if events.empty:
            return _empty(self.name)
        work = _with_date(events)
        groups = work[["date", "ticker"]].drop_duplicates()
        execution = work.loc[
            pd.to_numeric(work["event_type"], errors="coerce").eq(EVENT_EXECUTE)
        ].copy()
        if execution.empty:
            groups[self.name] = np.nan
        else:
            volume = pd.to_numeric(execution["volume"], errors="coerce")
            side = pd.to_numeric(execution["side"], errors="coerce")
            execution["_volume"] = volume
            execution["_signed_volume"] = np.where(
                side.eq(1), volume, np.where(side.eq(-1), -volume, 0.0)
            )
            totals = execution.groupby(["date", "ticker"], sort=False)["_volume"].sum(
                min_count=1
            )
            signed = execution.groupby(["date", "ticker"], sort=False)[
                "_signed_volume"
            ].sum(min_count=1)
            value = signed / totals.where(totals > 0)
            groups = groups.merge(
                value.rename(self.name).reset_index(), on=["date", "ticker"], how="left"
            )
        return groups.sort_values(["date", "ticker"], kind="mergesort").reset_index(
            drop=True
        )
