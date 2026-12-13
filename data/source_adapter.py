"""数据源适配器抽象基类 — 封装外部原始数据拉取与通用防护。

每个外部数据源实现一个子类并产出原始 DataFrame，格式转换交由 ``normalizers/`` 负责。
通过 ``SourceAdapter.__init_subclass__`` 自动注入限流、指数退避重试与超时控制；
水位线以子类自定义格式原样持久化于 ``raw/{source}/.watermarks.json``。
"""

from __future__ import annotations

import concurrent.futures
import json
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import date
from functools import wraps
from pathlib import Path
from typing import Any, Callable, Literal

import pandas as pd
from core.config import DATA_ROOT, _data_root_var

# requests 异常并非内置 ConnectionError/TimeoutError 子类，需单独纳入重试集合
try:
    from requests.exceptions import (
        ConnectionError as RequestsConnectionError,
        HTTPError,
        Timeout as RequestsTimeout,
    )

    _REQUESTS_EXCEPTIONS: tuple[type[BaseException], ...] = (
        RequestsConnectionError,
        RequestsTimeout,
    )
except ImportError:  # pragma: no cover
    from urllib.error import HTTPError  # type: ignore[assignment]

    _REQUESTS_EXCEPTIONS = ()

logger = logging.getLogger(__name__)

__all__ = [
    "FetchResult",
    "SourceDataset",
    "SourceAdapter",
    "FetchTimeoutError",
    "read_watermark",
    "write_watermark",
    "RETRY_ON",
    "RETRY_MAX_RETRIES",
    "RETRY_BACKOFF_BASE",
    "FETCH_TIMEOUT",
    "WATERMARK_FILENAME",
]

# --- 防护参数配置（手写实现，不引入第三方重试库） ---
FETCH_TIMEOUT: float = 120.0
RETRY_MAX_RETRIES: int = 3
RETRY_BACKOFF_BASE: float = 2.0
RETRY_ON: tuple[type[BaseException], ...] = (
    ConnectionError,
    TimeoutError,
    HTTPError,
    *_REQUESTS_EXCEPTIONS,
)

WATERMARK_FILENAME = ".watermarks.json"


class FetchTimeoutError(TimeoutError):
    """单次拉取超过 ``FETCH_TIMEOUT`` 时抛出。"""


#: 数据源适配器与标准化器的数据集标识字面量类型。
SourceDataset = Literal[
    "stock",
    "stock_minute",
    "stock_basic",
    "fundamental",
    "fundamental_income",
    "fundamental_balance",
    "fundamental_cashflow",
    "fundamental_indicator",
    "fundamental_segment",
    "fundamental_consensus",
    "daily_status",
    "corporate_actions",
    "restricted_release",
    "repurchase",
    "holder_trade",
    "pledge",
    "auction",
    "limit_pool",
    "chips_perf",
    "etf",
    "etf_minute",
    "etf_fundamental",
    "etf_tick",
    "index",
    "index_basic",
    "industry",
    "index_weights",
    "convertible",
    "futures",
    "option",
    "calendar",
]


# --- FetchResult ---
@dataclass
class FetchResult:
    """原始拉取结果，保留数据源原生列与数值。"""

    df: pd.DataFrame
    source: str
    dataset: SourceDataset | str
    trade_date: date
    row_count: int
    watermark: str | None


# --- 限流、重试与超时装饰器 ---
def _rate_limit(requests_per_second: float) -> Callable:
    """按 *requests_per_second* 限制调用频率（闭包内维护上次调用的单调时钟）。"""
    min_interval = 1.0 / requests_per_second if requests_per_second > 0 else 0.0

    def decorator(func: Callable) -> Callable:
        last_call: list[float] = [0.0]

        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            if min_interval > 0:
                elapsed = time.monotonic() - last_call[0]
                if elapsed < min_interval:
                    time.sleep(min_interval - elapsed)
            last_call[0] = time.monotonic()
            return func(*args, **kwargs)

        return wrapper

    return decorator


def _retry(
    max_retries: int = RETRY_MAX_RETRIES,
    backoff_base: float = RETRY_BACKOFF_BASE,
    initial_wait: float = 1.0,
    retry_on: tuple[type[BaseException], ...] = RETRY_ON,
) -> Callable:
    """对 *retry_on* 异常执行指数退避重试（默认间隔 1s / 2s / 4s）。"""

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except retry_on as exc:
                    if attempt == max_retries:
                        raise
                    wait = initial_wait * backoff_base**attempt
                    logger.warning(
                        "retry %d/%d for %s after %s: %s — waiting %.1fs",
                        attempt + 1,
                        max_retries,
                        func.__qualname__,
                        type(exc).__name__,
                        exc,
                        wait,
                    )
                    time.sleep(wait)
            raise RuntimeError("unreachable")  # pragma: no cover

        return wrapper

    return decorator


def _timeout(seconds: float) -> Callable:
    """基于单线程执行器的线程安全墙钟超时控制；超时后立即放行并返回 :class:`FetchTimeoutError`。"""

    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
            try:
                future = pool.submit(func, *args, **kwargs)
                try:
                    return future.result(timeout=seconds)
                except concurrent.futures.TimeoutError:
                    raise FetchTimeoutError(
                        f"{func.__qualname__} timed out after {seconds}s"
                    ) from None
            finally:
                pool.shutdown(wait=False)

        return wrapper

    return decorator


def _apply_fetch_guards(fetch_fn: Callable, requests_per_second: float) -> Callable:
    """按由外到内 ``retry -> timeout -> rate_limit`` 顺序包裹 *fetch_fn*，避免退避等待消耗单次超时预算。"""
    guarded = _rate_limit(requests_per_second)(fetch_fn)  # 最内层限流
    guarded = _timeout(FETCH_TIMEOUT)(guarded)  # 中间层超时
    guarded = _retry()(guarded)  # 最外层重试
    return guarded


# --- 水位线持久化（raw/{source}/.watermarks.json） ---
def _watermark_path(source: str, data_root: Path) -> Path:
    return data_root / "raw" / source / WATERMARK_FILENAME


def read_watermark(source: str, table: str, data_root: Path) -> str | None:
    """读取指定 ``source / table`` 的水位线字符串，缺失或损坏时返回 ``None``。"""
    path = _watermark_path(source, data_root)
    if not path.exists():
        return None
    try:
        data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        logger.warning("corrupt watermark file %s — treating as absent", path)
        return None
    value = data.get(table)
    return str(value) if value is not None else None


def write_watermark(source: str, table: str, watermark: str, data_root: Path) -> None:
    """原子持久化 ``source / table`` 水位线（幂等安全）。"""
    path = _watermark_path(source, data_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {}
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            logger.warning("corrupt watermark file %s — overwriting", path)
    data[table] = watermark
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


# --- SourceAdapter 抽象基类 ---
class SourceAdapter(ABC):
    """外部数据源抽象基类；子类定义时通过 ``__init_subclass__`` 自动注入限流、重试与超时防护。"""

    requests_per_second: float = 5.0

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        if "fetch" in cls.__dict__:
            cls.fetch = _apply_fetch_guards(cls.fetch, cls.requests_per_second)  # type: ignore[method-assign]

    @abstractmethod
    def fetch(
        self,
        dataset: SourceDataset | str,
        trade_date: date,
        watermark: str | None = None,
    ) -> FetchResult:
        """拉取指定交易日与数据集的原始数据，返回保留源站列与值的 :class:`FetchResult`。"""

    @abstractmethod
    def list_datasets(self) -> list[str]:
        """返回该适配器支持拉取的数据集列表。"""

    def _latest_trade_date(self) -> date:
        """获取最近已发生的交易日（优先查交易所日历并截断至今日，防止探测未来交易日；失败则回退今日）。"""
        root = _data_root_var.get()
        if root is None:
            root = Path(DATA_ROOT)
        cal_path = next(
            (
                p
                for p in (
                    root / "asset/cn_calendar/SSE.parquet",
                    root / "asset/cn_calendar/sse.parquet",
                    root / "asset/calendar/sse.parquet",
                )
                if p.exists()
            ),
            root / "asset/cn_calendar/SSE.parquet",
        )
        if cal_path.exists():
            try:
                import duckdb

                row = duckdb.sql(
                    f"SELECT MAX(trade_date) FROM read_parquet('{cal_path}') "
                    f"WHERE trade_date <= CURRENT_DATE"
                ).fetchone()
                if row and row[0] is not None:
                    val = row[0]
                    parsed = (
                        val if isinstance(val, date) else date.fromisoformat(str(val))
                    )
                    return min(parsed, date.today())
            except Exception:
                logger.debug("asset calendar unreadable — falling back to wall clock")
        return date.today()

    def health_check(self) -> bool:
        """执行一次真实探测拉取以验证数据源可用性。"""
        datasets = self.list_datasets()
        if not datasets:
            return False
        try:
            trade_date = self._latest_trade_date()
            result = self.fetch(datasets[0], trade_date)
            return result is not None
        except Exception:
            return False

    def close(self) -> None:
        """释放底层连接资源（使用连接池的子类按需覆写）。"""
