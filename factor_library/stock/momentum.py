"""A股动量因子实现。"""

from __future__ import annotations

import numpy as np
import pandas as pd

from research.factor.interface import Factor


class Momentum20D(Factor):
    """20日动量因子：``close / close.shift(20) - 1``（含复权因子时使用后复权价以消除除权除息跳空）。"""

    name: str = "momentum_20d"
    description: str = "20日动量 (close / close.shift(20) - 1)"
    category: str = "time_series"
    frequency: str = "daily"
    asset_types: tuple[str, ...] = ("equity",)
    version: str = "1.0"

    def depends_on(self) -> list[str]:
        return ["cn_stock_bars_daily"]

    def compute(self, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        """按标的分组计算 20 个交易日动量，保留前 20 期 ``NaN`` 原始值。"""
        bars = data["cn_stock_bars_daily"]
        if bars.empty:
            return pd.DataFrame(columns=["date", "ticker", self.name])

        work = bars.sort_values(["ticker", "date"], kind="mergesort").reset_index(
            drop=True
        )
        close = work["close"].astype("float64")
        if "adjfactor" in work.columns:
            # 后复权价格：仅依赖当期及历史信息，且与前复权在收益率口径上等价
            price = close * work["adjfactor"].astype("float64")
        else:
            price = close

        prev = price.groupby(work["ticker"], sort=False).shift(20)
        valid = (prev > 0) & np.isfinite(price) & np.isfinite(prev)
        mom = pd.Series(np.nan, index=work.index, dtype="float64")
        mom.loc[valid] = price.loc[valid] / prev.loc[valid] - 1.0

        out = pd.DataFrame(
            {
                "date": work["date"].to_numpy(),
                "ticker": work["ticker"].to_numpy(),
                self.name: mom.to_numpy(dtype="float64"),
            }
        )
        return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(
            drop=True
        )
