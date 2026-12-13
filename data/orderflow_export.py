"""Parquet 规范表按需导出为 ``orderflow_engine`` 48B ``BinaryEventRecord`` 二进制流。

仅用于临时喂给 C++ ``orderflow_engine`` 回放或对拍工具，不在 ``$QUANT_DATA_ROOT/asset/``
落盘任何 ``.bin`` 文件（Parquet 为唯一持久化真相）。
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

# 与 Quant_cpp/libs/orderflow_engine/benchmarks/event_source.h::BinaryEventRecord 严格 48 字节对齐
BINARY_EVENT_DTYPE = np.dtype(
    [
        ("timestamp", "<u8"),
        ("seq", "<u8"),
        ("order_id", "<u8"),
        ("price", "<i8"),
        ("volume", "<i8"),
        ("type", "u1"),
        ("side", "i1"),
        ("reserved", "V6"),
    ]
)
assert BINARY_EVENT_DTYPE.itemsize == 48

# 与 Quant_cpp/python/bind.cpp::PYBIND11_NUMPY_DTYPE(ofe::Event, ...) 严格 48 字节对齐（无显式 reserved 字段）
PY_EVENT_DTYPE = np.dtype(
    [
        ("timestamp", "<u8"),
        ("seq", "<u8"),
        ("order_id", "<u8"),
        ("price", "<i8"),
        ("volume", "<i8"),
        ("type", "u1"),
        ("side", "i1"),
    ],
    align=True,
)
assert PY_EVENT_DTYPE.itemsize == 48

_DEFAULT_QUANT_CPP_PY = Path(
    "/Users/nachuan/Documents/Quant_cpp/build/python-release/python"
)


def import_orderflow_engine():
    """按需导入 ``Quant_cpp`` pybind11 扩展 ``orderflow_engine``。"""
    try:
        import orderflow_engine as oe  # type: ignore[import-not-found]

        return oe
    except ImportError:
        if (
            _DEFAULT_QUANT_CPP_PY.exists()
            and str(_DEFAULT_QUANT_CPP_PY) not in sys.path
        ):
            sys.path.insert(0, str(_DEFAULT_QUANT_CPP_PY))
        import orderflow_engine as oe  # type: ignore[import-not-found]

        return oe


def events_arrays_to_py_array(
    timestamp: np.ndarray,
    seq: np.ndarray,
    order_id: np.ndarray,
    price: np.ndarray,
    volume: np.ndarray,
    event_type: np.ndarray,
    side: np.ndarray,
) -> np.ndarray:
    """将连续列向量零拷贝封装为 ``orderflow_engine.extract_features`` 所需的 48B 结构化数组。"""
    n = len(timestamp)
    arr = np.empty(n, dtype=PY_EVENT_DTYPE)
    if n == 0:
        return arr
    arr["timestamp"] = np.asarray(timestamp, dtype=np.uint64)
    arr["seq"] = np.asarray(seq, dtype=np.uint64)
    arr["order_id"] = np.asarray(order_id, dtype=np.uint64)
    arr["price"] = np.asarray(price, dtype=np.int64)
    arr["volume"] = np.asarray(volume, dtype=np.int64)
    arr["type"] = np.asarray(event_type, dtype=np.uint8)
    arr["side"] = np.asarray(side, dtype=np.int8)
    return arr


def events_df_to_py_array(events_df: pd.DataFrame) -> np.ndarray:
    """将标准化 ``cn_stock_orderflow_events`` DataFrame 转为 ``orderflow_engine`` 48B 结构化数组。"""
    if len(events_df) == 0:
        return np.empty(0, dtype=PY_EVENT_DTYPE)
    return events_arrays_to_py_array(
        events_df["timestamp"].to_numpy(dtype=np.uint64, copy=False),
        events_df["seq"].to_numpy(dtype=np.uint64, copy=False),
        events_df["order_id"].to_numpy(dtype=np.uint64, copy=False),
        events_df["price"].to_numpy(dtype=np.int64, copy=False),
        events_df["volume"].to_numpy(dtype=np.int64, copy=False),
        events_df["event_type"].to_numpy(dtype=np.uint8, copy=False),
        events_df["side"].to_numpy(dtype=np.int8, copy=False),
    )


def events_df_to_binary_array(events_df: pd.DataFrame) -> np.ndarray:
    """将标准化 ``cn_stock_orderflow_events`` DataFrame 转为 48B 结构化 NumPy 数组。"""
    n = len(events_df)
    arr = np.zeros(n, dtype=BINARY_EVENT_DTYPE)
    if n == 0:
        return arr
    arr["timestamp"] = events_df["timestamp"].to_numpy(dtype=np.uint64, copy=False)
    arr["seq"] = events_df["seq"].to_numpy(dtype=np.uint64, copy=False)
    arr["order_id"] = events_df["order_id"].to_numpy(dtype=np.uint64, copy=False)
    arr["price"] = events_df["price"].to_numpy(dtype=np.int64, copy=False)
    arr["volume"] = events_df["volume"].to_numpy(dtype=np.int64, copy=False)
    arr["type"] = events_df["event_type"].to_numpy(dtype=np.uint8, copy=False)
    arr["side"] = events_df["side"].to_numpy(dtype=np.int8, copy=False)
    return arr


def export_parquet_ticker_to_bin(
    parquet_path: str | Path,
    ticker: str,
    out_bin_path: str | Path,
) -> int:
    """从按日 Parquet 规范表读取单只标的事件流，零解析写出 48B ``.bin`` 文件。"""
    table = pq.read_table(
        parquet_path,
        columns=[
            "timestamp",
            "seq",
            "order_id",
            "price",
            "volume",
            "event_type",
            "side",
        ],
        filters=[("ticker", "==", ticker)],
    )
    df = table.to_pandas()
    arr = events_df_to_binary_array(df)
    out = Path(out_bin_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    arr.tofile(out)
    return len(arr)
