"""端到端运行并落盘 ``momentum_20d`` 日频股票因子。

流程：
1. 注册 ``Momentum20D`` 到 ``FactorDAG`` 并执行 ``compute_factor``。
2. 按 ``full`` 或 ``append`` 模式写入 ``$QUANT_DATA_ROOT/factors/daily/momentum_20d/v1.0/``。
3. 刷新 DuckDB ``factor_daily.momentum_20d`` 视图。
4. 对比文件存储直读与 DuckDB 查询结果的一致性，并输出 ``diagnose_factor`` 与 ``metadata.json`` 摘要。
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import timedelta
from pathlib import Path
from typing import Sequence

import numpy as np
import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.config import get_data_root  # noqa: E402
from data.data_api import DataAPI  # noqa: E402
from data.data_api import load_factor as load_factor_duckdb  # noqa: E402
from factor_library.stock.momentum import Momentum20D  # noqa: E402
from research.factor.governance import diagnose_factor  # noqa: E402
from research.factor.runtime import FactorDAG, compute_factor  # noqa: E402
from research.factor.storage import (  # noqa: E402
    load_factor as load_factor_storage,
    save_factor_append,
    save_factor_full,
)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compute, persist, and verify the momentum_20d daily stock factor."
    )
    parser.add_argument("--start", default="2024-01-01", help="Start date (YYYY-MM-DD)")
    parser.add_argument("--end", default="2026-11-27", help="End date (YYYY-MM-DD)")
    parser.add_argument(
        "--mode",
        choices=("full", "append"),
        default="full",
        help="Write mode: full overwrite or incremental append",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=60,
        help="Calendar lookback days for shift(20) warmup when --mode append",
    )
    parser.add_argument(
        "--base-dir",
        default=None,
        help="Optional override for factor storage base directory",
    )
    parser.add_argument(
        "--register-views",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Whether to register DuckDB views in catalog.duckdb",
    )
    return parser.parse_args(argv)


def _slice_date_window(df: pd.DataFrame, start: str, end: str) -> pd.DataFrame:
    if df.empty:
        return df
    dates = pd.to_datetime(df["date"], format="mixed").dt.date
    start_d = pd.to_datetime(start).date()
    end_d = pd.to_datetime(end).date()
    return df.loc[(dates >= start_d) & (dates <= end_d)].reset_index(drop=True)


def run_pipeline(
    *,
    start: str,
    end: str,
    mode: str = "full",
    lookback_days: int = 60,
    base_dir: str | Path | None = None,
    register_views: bool = True,
) -> dict:
    """执行计算、落盘、视图注册与回读校验，返回摘要字典。"""
    factor = Momentum20D()
    dag = FactorDAG()
    dag.register(factor)

    compute_start = start
    if mode == "append" and lookback_days > 0:
        compute_start = (
            pd.to_datetime(start).date() - timedelta(days=lookback_days)
        ).isoformat()

    result = compute_factor(dag, factor.name, compute_start, end)
    if compute_start < start:
        result = _slice_date_window(result, start, end)

    if mode == "full":
        save_factor_full(factor, result, base_dir=base_dir)
    elif mode == "append":
        save_factor_append(factor, result, base_dir=base_dir)
    else:
        raise ValueError(f"unsupported mode {mode!r}")

    duckdb_verified = False
    if register_views and base_dir is None:
        with DataAPI(read_only=False) as api:
            api.register_views()

    storage_df = load_factor_storage(
        factor.name,
        start,
        end,
        version=factor.version,
        base_dir=base_dir,
        frequency=factor.frequency,
    )

    if register_views and base_dir is None:
        duckdb_df = load_factor_duckdb(
            factor.name,
            start=start,
            end=end,
            freq=factor.frequency,
        )
        if len(storage_df) != len(duckdb_df):
            raise AssertionError(
                f"row count mismatch: storage={len(storage_df)} vs duckdb={len(duckdb_df)}"
            )
        if not storage_df.empty:
            s_left = storage_df[factor.name].to_numpy(dtype="float64")
            s_right = duckdb_df[factor.name].to_numpy(dtype="float64")
            if not np.allclose(s_left, s_right, rtol=0.0, atol=1e-12, equal_nan=True):
                raise AssertionError(
                    "numeric mismatch between storage.load_factor and data_api.load_factor"
                )
        duckdb_verified = True

    diag = diagnose_factor(storage_df, factor.name)
    if "min_date" in diag and diag["min_date"] is not None:
        diag["min_date"] = str(diag["min_date"])

    resolved_base = (
        Path(base_dir) if base_dir is not None else get_data_root() / "factors"
    )
    meta_path = (
        resolved_base
        / factor.frequency
        / factor.name
        / f"v{factor.version}"
        / "metadata.json"
    )
    metadata = json.loads(meta_path.read_text(encoding="utf-8"))

    return {
        "mode": mode,
        "start": start,
        "end": end,
        "computed_rows": int(len(result)),
        "loaded_rows": int(len(storage_df)),
        "duckdb_verified": duckdb_verified,
        "metadata_path": str(meta_path),
        "metadata": {
            "factor_name": metadata.get("factor_name"),
            "version": metadata.get("version"),
            "date_range": metadata.get("date_range"),
            "row_count": metadata.get("row_count"),
            "file_count": metadata.get("file_count"),
            "created_at": metadata.get("created_at"),
            "updated_at": metadata.get("updated_at"),
            "data_hash": metadata.get("data_hash"),
        },
        "diagnostics": diag,
    }


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    summary = run_pipeline(
        start=args.start,
        end=args.end,
        mode=args.mode,
        lookback_days=args.lookback_days,
        base_dir=args.base_dir,
        register_views=args.register_views,
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
