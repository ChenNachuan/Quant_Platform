"""同花顺（扶摇 / StraightFlush）数据源适配器。

协议与契约要点：
* 鉴权头 ``X-api-key`` 按显式 ``token`` → 环境变量 → ``config/.env`` 顺序解析。
* HTTP 429 / 5xx 及业务码 ``4001/5001/5002/5003`` 触发可重试异常。
* A 股日线显式传入 ``adjust="none"``（接口默认前复权），保证拉取未复权原始价。
* ``/api/*/historical-batch`` 单次最多传 10 个 ``thscode``，时间参数为 ``Asia/Shanghai`` 毫秒时间戳。
* ``stock_basic`` 与 ``index_basic`` 通过 ``/api/meta/tickers/list`` 分页拉取基础档案；
  ``corporate_actions`` 通过 ``/api/dump/market-dumps/adjustment-factors/download-url`` 拉取全历史除权除息文件。
"""

from __future__ import annotations

import io
import logging
import os
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from core.config import load_secrets
from data.source_adapter import FETCH_TIMEOUT, FetchResult, SourceAdapter, SourceDataset

logger = logging.getLogger(__name__)

__all__ = ["StraightFlushAdapter"]

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_DEFAULT_BASE_URL = "https://fuyao.aicubes.cn"
_BATCH_SIZE = 10  # historical-batch 接口单次最多 10 个代码
_TICKER_LIST_PAGE_LIMIT = 10_000
_CALENDAR_EPOCH = date(1990, 12, 19)
_CALENDAR_CHUNK_YEARS = 10

_TOKEN_ENV_KEYS = (
    "STRIGHT_FLUSH_TOKEN",
    "STRAIGHT_FLUSH_TOKEN",
    "HITHINK_FINANCE_API_KEY",
)

_RETRYABLE_BUSINESS_CODES = frozenset({4001, 5001, 5002, 5003})
_AUTH_BUSINESS_CODES = frozenset({2001, 2003})
_EMPTY_BUSINESS_CODES = frozenset({3001, 3002})

_SUPPORTED_DATASETS = [
    "stock",
    "stock_basic",
    "index_basic",
    "corporate_actions",
    "fundamental_income",
    "fundamental_balance",
    "fundamental_cashflow",
    "fundamental_indicator",
    "auction",
    "limit_pool",
    "etf",
    "etf_fundamental",
    "index",
    "futures",
    "option",
    "calendar",
]

_META_DATASET_MAP: dict[str, str] = {
    "stock": "a-share",
    "stock_basic": "a-share",
    "fundamental_income": "a-share",
    "fundamental_balance": "a-share",
    "fundamental_cashflow": "a-share",
    "fundamental_indicator": "a-share",
    "auction": "a-share",
    "index_basic": "a-share-index",
    "etf": "fund-etf",
    "etf_fundamental": "fund-etf",
    "index": "a-share-index",
    "futures": "futures",
    "option": "options",
}


def _read_fuyao_secrets(secrets_path: str | Path) -> dict[str, str]:
    path = Path(secrets_path)
    if not path.is_file():
        return {}
    try:
        return load_secrets(str(path))
    except OSError:
        logger.debug("could not read secrets file %s", path)
        return {}


def _shanghai_day_bounds_ms(trade_date: date) -> tuple[int, int]:
    start_dt = datetime(
        trade_date.year, trade_date.month, trade_date.day, 0, 0, 0, tzinfo=_SHANGHAI_TZ
    )
    end_dt = datetime(
        trade_date.year,
        trade_date.month,
        trade_date.day,
        23,
        59,
        59,
        999_000,
        tzinfo=_SHANGHAI_TZ,
    )
    return int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)


def _dedup_preserve_order(codes: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for raw in codes:
        code = raw.strip()
        if code and code not in seen:
            seen.add(code)
            result.append(code)
    return result


class StraightFlushAdapter(SourceAdapter):
    """通过同花顺扶摇 HTTP API 拉取原始行情、基础档案与公司行动数据。"""

    requests_per_second = 5.0

    _SUPPORTED_DATASETS = _SUPPORTED_DATASETS

    def __init__(
        self,
        token: str | None = None,
        base_url: str = _DEFAULT_BASE_URL,
        secrets_path: str | Path = "config/.env",
        symbols: list[str] | None = None,
    ) -> None:
        self._explicit_token = token.strip() if token else ""
        self._secrets_path = secrets_path
        self._base_url = base_url.rstrip("/")
        self._symbols = _dedup_preserve_order(symbols) if symbols else None
        self._session: requests.Session | None = None

    def _ensure_session(self) -> requests.Session:
        if self._session is None:
            self._session = requests.Session()
        return self._session

    def _resolve_token(self) -> str:
        if self._explicit_token:
            return self._explicit_token
        for key in _TOKEN_ENV_KEYS:
            val = os.environ.get(key, "").strip()
            if val:
                return val
        secrets = _read_fuyao_secrets(self._secrets_path)
        for key in _TOKEN_ENV_KEYS:
            val = secrets.get(key, "").strip()
            if val:
                return val
        return ""

    def _headers(self) -> dict[str, str]:
        token = self._resolve_token()
        if not token:
            raise ValueError(
                "STRIGHT_FLUSH_TOKEN (or HITHINK_FINANCE_API_KEY) is required "
                "(set in env or config/.env, or pass token=)"
            )
        return {"X-api-key": token}

    def list_datasets(self) -> list[str]:
        return list(self._SUPPORTED_DATASETS)

    def _request_json(
        self, path: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        session = self._ensure_session()
        resp = session.get(
            f"{self._base_url}{path}",
            params=params,
            headers=self._headers(),
            timeout=FETCH_TIMEOUT,
        )
        if resp.status_code in (401, 403):
            raise PermissionError(
                f"Fuyao API unauthorized/forbidden ({resp.status_code}): {resp.text}"
            )
        if resp.status_code == 429 or resp.status_code >= 500:
            resp.raise_for_status()
        if resp.status_code >= 400:
            raise ValueError(f"Fuyao API HTTP error ({resp.status_code}): {resp.text}")

        payload: dict[str, Any] = resp.json()
        code = payload.get("code")
        if code == 0:
            return payload

        msg = payload.get("message", "")
        req_id = payload.get("request_id", "")
        if code in _RETRYABLE_BUSINESS_CODES:
            raise requests.exceptions.HTTPError(
                f"Fuyao API transient error {code}: {msg} (request_id={req_id})",
                response=resp,
            )
        if code in _AUTH_BUSINESS_CODES:
            raise PermissionError(
                f"Fuyao API auth error {code}: {msg} (request_id={req_id})"
            )
        if code in _EMPTY_BUSINESS_CODES:
            logger.debug(
                "Fuyao API returned empty-data code %s for %s: %s", code, path, msg
            )
            return {
                "code": code,
                "message": msg,
                "request_id": req_id,
                "data": {"item": []},
            }
        raise ValueError(f"Fuyao API error {code}: {msg} (request_id={req_id})")

    def _resolve_thscodes(self, dataset: str) -> list[str]:
        if self._symbols is not None:
            return list(self._symbols)

        fuyao_type = _META_DATASET_MAP[dataset]
        codes: list[str] = []
        offset = 0
        while True:
            payload = self._request_json(
                "/api/meta/tickers/list",
                params={
                    "asset_type": fuyao_type,
                    "limit": _TICKER_LIST_PAGE_LIMIT,
                    "offset": offset,
                },
            )
            items = (payload.get("data") or {}).get("item") or []
            for entry in items:
                thscode = entry.get("thscode")
                if thscode:
                    codes.append(str(thscode))
            if len(items) < _TICKER_LIST_PAGE_LIMIT:
                break
            offset += _TICKER_LIST_PAGE_LIMIT
        return _dedup_preserve_order(codes)

    def fetch(
        self,
        dataset: SourceDataset | str,
        trade_date: date,
        watermark: str | None = None,
    ) -> FetchResult:
        if dataset not in self._SUPPORTED_DATASETS:
            raise ValueError(f"unsupported dataset: {dataset!r}")

        if dataset == "calendar":
            df = self._fetch_calendar(trade_date)
        elif dataset == "stock_basic":
            df = self._fetch_stock_basic()
        elif dataset == "index_basic":
            df = self._fetch_meta_list("a-share-index")
        elif dataset == "corporate_actions":
            df = self._fetch_corporate_actions(trade_date)
        elif dataset in (
            "fundamental_income",
            "fundamental_balance",
            "fundamental_cashflow",
        ):
            df = self._fetch_financial_statements(dataset, trade_date)
        elif dataset == "fundamental_indicator":
            df = self._fetch_financial_indicators(trade_date)
        elif dataset == "auction":
            df = self._fetch_auction(trade_date)
        elif dataset == "limit_pool":
            df = self._fetch_limit_pool(trade_date)
        elif dataset == "etf_fundamental":
            df = self._fetch_etf_fundamental(trade_date)
        else:
            start_ms, end_ms = _shanghai_day_bounds_ms(trade_date)
            thscodes = self._resolve_thscodes(dataset)
            if dataset == "stock":
                df = self._fetch_batch_bars(
                    "/api/a-share/prices/historical-batch",
                    thscodes,
                    start_ms,
                    end_ms,
                    adjust="none",  # 原始未复权价格
                )
            elif dataset == "etf":
                df = self._fetch_batch_bars(
                    "/api/fund/market/historical-batch",
                    thscodes,
                    start_ms,
                    end_ms,
                )
            elif dataset == "index":
                df = self._fetch_batch_bars(
                    "/api/a-share-index/prices/historical-batch",
                    thscodes,
                    start_ms,
                    end_ms,
                )
            elif dataset == "futures":
                df = self._fetch_single_daily(
                    "/api/futures/prices/daily",
                    thscodes,
                    start_ms,
                    end_ms,
                )
            elif dataset == "option":
                df = self._fetch_single_daily(
                    "/api/options/prices/daily",
                    thscodes,
                    start_ms,
                    end_ms,
                )
            else:  # pragma: no cover
                raise ValueError(f"unsupported dataset: {dataset!r}")

        return FetchResult(
            df=df,
            source="straightflush",
            dataset=dataset,
            trade_date=trade_date,
            row_count=len(df),
            watermark=trade_date.strftime("%Y%m%d"),
        )

    def _fetch_meta_list(self, asset_type: str) -> pd.DataFrame:
        items: list[dict[str, Any]] = []
        offset = 0
        while True:
            payload = self._request_json(
                "/api/meta/tickers/list",
                params={
                    "asset_type": asset_type,
                    "limit": _TICKER_LIST_PAGE_LIMIT,
                    "offset": offset,
                },
            )
            batch = (payload.get("data") or {}).get("item") or []
            items.extend(batch)
            if len(batch) < _TICKER_LIST_PAGE_LIMIT:
                break
            offset += _TICKER_LIST_PAGE_LIMIT
        df = pd.DataFrame(items)
        if self._symbols and "thscode" in df.columns:
            df = df[df["thscode"].isin(self._symbols)].reset_index(drop=True)
        return df

    def _fetch_stock_basic(self) -> pd.DataFrame:
        return self._fetch_meta_list("a-share")

    def _fetch_corporate_actions(self, trade_date: date) -> pd.DataFrame:
        payload = self._request_json(
            "/api/dump/market-dumps/adjustment-factors/download-url"
        )
        data = payload.get("data") or {}
        presigned_url = data.get("presigned_url") or data.get("download_url")
        if not presigned_url:
            raise ValueError("Fuyao adjustment-factors response missing presigned_url")
        session = self._ensure_session()
        resp = session.get(str(presigned_url), timeout=FETCH_TIMEOUT)
        resp.raise_for_status()
        df = pd.read_parquet(io.BytesIO(resp.content))
        if df.empty:
            return df
        if "ex_date_ms" in df.columns:
            ex_dt = (
                pd.to_datetime(
                    pd.to_numeric(df["ex_date_ms"], errors="coerce"),
                    unit="ms",
                    utc=True,
                )
                .dt.tz_convert(_SHANGHAI_TZ)
                .dt.date
            )
            df = df[ex_dt.notna() & (ex_dt <= trade_date)].copy()
        elif "ex_date" in df.columns:
            ex_dt = pd.to_datetime(df["ex_date"], errors="coerce").dt.date
            df = df[ex_dt.notna() & (ex_dt <= trade_date)].copy()
        if self._symbols and "thscode" in df.columns:
            df = df[df["thscode"].isin(self._symbols)].copy()
        return df.reset_index(drop=True)

    def _fetch_batch_bars(
        self,
        endpoint: str,
        thscodes: list[str],
        start_ms: int,
        end_ms: int,
        adjust: str | None = None,
    ) -> pd.DataFrame:
        if not thscodes:
            return pd.DataFrame()

        rows: list[dict[str, Any]] = []
        for i in range(0, len(thscodes), _BATCH_SIZE):
            batch = thscodes[i : i + _BATCH_SIZE]
            params: dict[str, Any] = {
                "thscodes": ",".join(batch),
                "interval": "1d",
                "start": start_ms,
                "end": end_ms,
            }
            if adjust is not None:
                params["adjust"] = adjust
            payload = self._request_json(endpoint, params=params)
            data = payload.get("data") or {}
            for entry in data.get("item") or []:
                code = entry.get("thscode")
                for bar in entry.get("item") or []:
                    row = dict(bar)
                    if code and "thscode" not in row:
                        row["thscode"] = code
                    rows.append(row)

        return pd.DataFrame(rows)

    def _fetch_single_daily(
        self,
        endpoint: str,
        thscodes: list[str],
        start_ms: int,
        end_ms: int,
    ) -> pd.DataFrame:
        if not thscodes:
            return pd.DataFrame()

        rows: list[dict[str, Any]] = []
        for code in thscodes:
            payload = self._request_json(
                endpoint,
                params={
                    "thscode": code,
                    "start": start_ms,
                    "end": end_ms,
                    "time_period": "day_1",
                },
            )
            data = payload.get("data") or {}
            for bar in data.get("item") or []:
                row = dict(bar)
                if "thscode" not in row:
                    row["thscode"] = code
                rows.append(row)

        return pd.DataFrame(rows)

    def _fetch_calendar(self, trade_date: date) -> pd.DataFrame:
        # 接口单次上限 10 个自然年：拉取截至 trade_date 的近 10 年交易日历
        start_day = date(max(1990, trade_date.year - 9), 1, 1)
        start_str = start_day.strftime("%Y%m%d")
        end_str = trade_date.strftime("%Y%m%d")
        payload = self._request_json(
            "/api/a-share/calendar/trading-days",
            params={"start_date": start_str, "end_date": end_str},
        )
        items = (payload.get("data") or {}).get("item") or []
        return pd.DataFrame(items)

    def fetch_full_calendar(
        self,
        start_date: date = _CALENDAR_EPOCH,
        end_date: date | None = None,
    ) -> pd.DataFrame:
        """按 10 个自然年分片拉取完整 A 股交易日历（规避单次查询上限，去重并升序返回）。"""
        if end_date is None:
            end_date = date(date.today().year + 1, 12, 31)
        if start_date > end_date:
            return pd.DataFrame()

        items: list[dict[str, Any]] = []
        cur_start = start_date
        while cur_start <= end_date:
            chunk_end_year = min(
                end_date.year, cur_start.year + _CALENDAR_CHUNK_YEARS - 1
            )
            chunk_end = min(end_date, date(chunk_end_year, 12, 31))
            payload = self._request_json(
                "/api/a-share/calendar/trading-days",
                params={
                    "start_date": cur_start.strftime("%Y%m%d"),
                    "end_date": chunk_end.strftime("%Y%m%d"),
                },
            )
            batch = (payload.get("data") or {}).get("item") or []
            items.extend(batch)
            if chunk_end >= end_date:
                break
            cur_start = date(chunk_end.year + 1, 1, 1)

        df = pd.DataFrame(items)
        if df.empty:
            return df
        if "date" in df.columns:
            df = (
                df.drop_duplicates(subset=["date"])
                .sort_values("date")
                .reset_index(drop=True)
            )
        elif "date_ms" in df.columns:
            df = (
                df.drop_duplicates(subset=["date_ms"])
                .sort_values("date_ms")
                .reset_index(drop=True)
            )
        return df

    def _fetch_financial_statements(
        self, dataset: str, trade_date: date
    ) -> pd.DataFrame:
        endpoint_map = {
            "fundamental_income": "/api/a-share/financials/income-statements-batch",
            "fundamental_balance": "/api/a-share/financials/balance-sheets-batch",
            "fundamental_cashflow": "/api/a-share/financials/cash-flow-statements-batch",
        }
        endpoint = endpoint_map[dataset]
        thscodes = self._resolve_thscodes(dataset)
        start_ms, end_ms = _shanghai_day_bounds_ms(trade_date)
        rows: list[dict[str, Any]] = []
        for idx in range(0, len(thscodes), _BATCH_SIZE):
            batch = thscodes[idx : idx + _BATCH_SIZE]
            payload = self._request_json(
                endpoint,
                params={
                    "thscodes": ",".join(batch),
                    "period": "quarterly",
                    "start": start_ms,
                    "end": end_ms,
                },
            )
            items = (payload.get("data") or {}).get("item") or []
            for item in items:
                if isinstance(item, dict):
                    rows.append(item)
        return pd.DataFrame(rows)

    def _fetch_financial_indicators(self, trade_date: date) -> pd.DataFrame:
        q_idx = (trade_date.month - 1) // 3 + 1
        report = f"{trade_date.year}-{q_idx}"
        thscodes = self._resolve_thscodes("fundamental_indicator")
        rows: list[dict[str, Any]] = []
        for code in thscodes:
            payload = self._request_json(
                "/api/a-share/financials/indicators",
                params={"thscode": code, "report": report},
            )
            data = payload.get("data") or {}
            flat: dict[str, Any] = {
                "thscode": data.get("thscode", code),
                "report": data.get("report", report),
                "report_date": trade_date.strftime("%Y-%m-%d"),
                "ann_date": trade_date.strftime("%Y-%m-%d"),
            }
            for ab in data.get("abilities") or []:
                for ind in ab.get("indicators") or []:
                    key = ind.get("index_id")
                    if key:
                        flat[key] = ind.get("value")
            if len(flat) > 4:
                rows.append(flat)
        return pd.DataFrame(rows)

    def _fetch_auction(self, trade_date: date) -> pd.DataFrame:
        thscodes = self._resolve_thscodes("auction")
        rows: list[dict[str, Any]] = []
        date_str = trade_date.strftime("%Y-%m-%d")
        for idx in range(0, len(thscodes), 100):
            batch = thscodes[idx : idx + 100]
            payload = self._request_json(
                "/api/a-share/auction/snapshot",
                params={"thscodes": ",".join(batch), "stage": "final"},
            )
            items = (payload.get("data") or {}).get("item") or []
            for item in items:
                if isinstance(item, dict):
                    row = dict(item)
                    row.setdefault("trade_date", date_str)
                    rows.append(row)
        return pd.DataFrame(rows)

    def _fetch_limit_pool(self, trade_date: date) -> pd.DataFrame:
        start_ms, _ = _shanghai_day_bounds_ms(trade_date)
        date_str = trade_date.strftime("%Y-%m-%d")
        endpoints = (
            ("up", "/api/a-share/special-data/limit-up-pool"),
            ("down", "/api/a-share/special-data/limit-down-pool"),
            ("break", "/api/a-share/special-data/limit-break-pool"),
        )
        rows: list[dict[str, Any]] = []
        for pool_type, endpoint in endpoints:
            page = 1
            while True:
                payload = self._request_json(
                    endpoint,
                    params={"date_ms": start_ms, "page": page, "size": 200},
                )
                items = (payload.get("data") or {}).get("item") or []
                for item in items:
                    if isinstance(item, dict):
                        row = dict(item)
                        row["pool_type"] = pool_type
                        row.setdefault("trade_date", date_str)
                        rows.append(row)
                if len(items) < 200:
                    break
                page += 1
        return pd.DataFrame(rows)

    def _fetch_etf_fundamental(self, trade_date: date) -> pd.DataFrame:
        thscodes = self._resolve_thscodes("etf_fundamental")
        date_str = trade_date.strftime("%Y-%m-%d")
        rows: list[dict[str, Any]] = []
        for code in thscodes:
            payload = self._request_json(
                "/api/fund/performance/nav",
                params={"thscode": code, "range": "week", "nav_type": "unit,adj"},
            )
            items = (payload.get("data") or {}).get("item") or []
            for item in items:
                if isinstance(item, dict):
                    row = dict(item)
                    row.setdefault("thscode", code)
                    if str(row.get("nav_date", ""))[:10] == date_str:
                        rows.append(row)
        return pd.DataFrame(rows)

    def health_check(self) -> bool:
        """通过轻量级代码列表接口探测鉴权与连通性。"""
        try:
            payload = self._request_json(
                "/api/meta/tickers/list",
                params={"asset_type": "a-share", "limit": 1, "offset": 0},
            )
            items = (payload.get("data") or {}).get("item") or []
            return len(items) > 0
        except Exception:
            return False

    def close(self) -> None:
        if self._session is not None:
            try:
                self._session.close()
            finally:
                self._session = None
