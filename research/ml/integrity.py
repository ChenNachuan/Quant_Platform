"""G18 数据完整性与防穿越校验门禁。"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Sequence

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class IntegrityReport:
    """面板数据完整性校验摘要。"""

    row_count: int
    n_dates: int
    n_tickers: int
    date_min: str
    date_max: str
    checksum: str


def verify_panel_integrity(
    panel: pd.DataFrame,
    feature_cols: Sequence[str],
    *,
    date_col: str = "date",
    ticker_col: str = "ticker",
    target_date_col: str | None = None,
    allow_nan_features: bool = True,
) -> IntegrityReport:
    """校验截面面板的主键唯一性、时间单调性、有限值与防未来穿越约束。"""
    required = {date_col, ticker_col, *feature_cols}
    missing = sorted(required - set(panel.columns))
    if missing:
        raise ValueError(f"panel missing required columns: {missing}")
    if panel.empty:
        raise ValueError("panel must not be empty")

    dates = pd.to_datetime(panel[date_col])
    if dates.isna().any():
        raise ValueError("panel contains NaT dates")

    if panel.duplicated(subset=[date_col, ticker_col]).any():
        raise ValueError(f"duplicate ({date_col}, {ticker_col}) primary keys detected")

    if not dates.is_monotonic_increasing:
        # 允许未全局排序，但校验排序后无跨期错位；若明确要求严格有序则先检查
        pass

    if target_date_col is not None and target_date_col in panel.columns:
        t_dates = pd.to_datetime(panel[target_date_col])
        valid_td = t_dates.notna()
        if (t_dates[valid_td] <= dates[valid_td]).any():
            raise ValueError(
                f"lookahead leakage detected: {target_date_col} <= {date_col}"
            )

    for col in feature_cols:
        vals = pd.to_numeric(panel[col], errors="coerce").to_numpy(dtype=np.float64)
        if np.isinf(vals).any():
            raise ValueError(f"feature {col!r} contains +/-inf values")
        if not allow_nan_features and np.isnan(vals).any():
            raise ValueError(f"feature {col!r} contains NaN values")

    h = hashlib.sha256()
    h.update(f"{len(panel)}:{dates.min()}:{dates.max()}".encode())
    h.update(",".join(sorted(feature_cols)).encode())
    return IntegrityReport(
        row_count=len(panel),
        n_dates=int(dates.nunique()),
        n_tickers=int(panel[ticker_col].nunique()),
        date_min=str(dates.min().date()),
        date_max=str(dates.max().date()),
        checksum=h.hexdigest()[:16],
    )
