"""Unit tests for data.orderflow_constants and core.config path helpers."""

from __future__ import annotations

from core.config import get_orderflow_verify_bin, get_quant_cpp_python_dir
from data.orderflow_cleaner import EVENT_ADD, EVENT_CANCEL, EVENT_EXECUTE
from data.orderflow_constants import (
    AFTERNOON_END_MS,
    AFTERNOON_END_NS,
    BINARY_EVENT_DTYPE,
    EVENT_MODIFY,
    MORNING_START_MS,
    MORNING_START_NS,
    NS_PER_MS,
    PY_EVENT_DTYPE,
)
from data.orderflow_export import (
    BINARY_EVENT_DTYPE as EXPORT_BINARY_DTYPE,
    PY_EVENT_DTYPE as EXPORT_PY_DTYPE,
)


def test_orderflow_constants_consistency() -> None:
    assert (EVENT_ADD, EVENT_CANCEL, EVENT_EXECUTE, EVENT_MODIFY) == (1, 2, 3, 4)
    assert MORNING_START_NS == MORNING_START_MS * NS_PER_MS
    assert AFTERNOON_END_NS == AFTERNOON_END_MS * NS_PER_MS
    assert BINARY_EVENT_DTYPE.itemsize == 48
    assert PY_EVENT_DTYPE.itemsize == 48
    assert EXPORT_BINARY_DTYPE == BINARY_EVENT_DTYPE
    assert EXPORT_PY_DTYPE == PY_EVENT_DTYPE


def test_config_quant_cpp_env_overrides(monkeypatch) -> None:
    monkeypatch.setenv("QUANT_CPP_PYTHON_DIR", "/tmp/custom_py")
    monkeypatch.setenv("ORDERFLOW_VERIFY_BIN", "/tmp/custom_bin")
    assert str(get_quant_cpp_python_dir()) == "/tmp/custom_py"
    assert str(get_orderflow_verify_bin()) == "/tmp/custom_bin"
