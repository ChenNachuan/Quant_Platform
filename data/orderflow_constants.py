"""Shared constants and binary dtypes for normalized L2 order-flow tables."""

from __future__ import annotations

import numpy as np

# 与 Quant_cpp/libs/orderflow_engine/include/orderflow_engine/types.h 严格对齐
EVENT_ADD: int = 1
EVENT_CANCEL: int = 2
EVENT_EXECUTE: int = 3
EVENT_MODIFY: int = 4

SIDE_BUY: int = 1
SIDE_SELL: int = -1
SIDE_UNKNOWN: int = 0

NS_PER_MS: int = 1_000_000

# HHMMSSmmm 定点毫秒时间边界（A 股连续竞价时段）
MORNING_START_MS: int = 93_000_000  # 09:30:00.000
MORNING_END_MS: int = 113_000_000  # 11:30:00.000
AFTERNOON_START_MS: int = 130_000_000  # 13:00:00.000
AFTERNOON_END_MS: int = 145_700_000  # 14:57:00.000

MORNING_START_NS: int = MORNING_START_MS * NS_PER_MS
MORNING_END_NS: int = MORNING_END_MS * NS_PER_MS
AFTERNOON_START_NS: int = AFTERNOON_START_MS * NS_PER_MS
AFTERNOON_END_NS: int = AFTERNOON_END_MS * NS_PER_MS

# 与 Quant_cpp/libs/orderflow_engine/benchmarks/event_source.h::BinaryEventRecord 严格 48B 对齐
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

# 与 Quant_cpp/python/bind.cpp::PYBIND11_NUMPY_DTYPE(ofe::Event, ...) 严格 48B 对齐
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
