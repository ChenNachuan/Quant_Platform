"""Tushare 数据源适配器（A 股基础信息、日线/指数行情、ETF 日线、交易日历、估值基本面、日频风控状态、公司行动、指数档案/行业分类/成分权重）。

协议要点：
* 为 Pro API 请求内置瞬态网络/50x 指数退避重试（``1s / 2s / 4s``；分钟级限频自动长退避重试）。
* ``stock_basic`` 汇总 ``L`` / ``D`` / ``P`` 状态去重。
* ``trade_cal`` 支撑 ``cn_calendar`` 全历史交易日历校验。
* ``index_daily`` 分页拉取支撑 ``cn_stock_index_bars_daily`` 三源多数投票校验。
* ``daily_basic``（2000 积分无限频）支撑 ``cn_stock_fundamental`` 全历史校验。
* ``fund_daily`` + ``fund_adj`` 支撑场内 ETF 日线行情与历史 K02 修复补缺。
* ``index_basic`` 按 ``SSE/SZSE/CSI/BSE/SW/CNI`` 六市场分页拉取支撑 ``cn_stock_index_basic``。
* ``industry`` 通过 ``index_member_all(is_new='Y')`` 分页拉取申万最新行业归属支撑 ``cn_stock_industry`` 校验/补充。
* ``index_weights`` 按核心指数代码拉取 ``index_weight`` 支撑 ``cn_stock_index_weights`` 交叉校验。
* ``fetch_stock_daily_range`` 支持按区间分页拉取 ``pro.daily`` 历史个股日线（配合 QDC 复权因子回补早期历史）。
* ``fetch_corporate_actions_by_tickers`` 支持按退市股等指定标的列表批量拉取 ``pro.dividend`` 全历史公司行动。
* 严格禁用限频极严的 ``adj_factor``（批量历史）与 ``stk_mins``。
"""

from __future__ import annotations

import logging
import os
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from core.config import load_secrets
from data.source_adapter import FetchResult, SourceAdapter, SourceDataset

logger = logging.getLogger(__name__)

__all__ = ["TushareAdapter"]

_TRANSIENT_TOKENS = (
    "timeout",
    "timed out",
    "connection",
    "remote end closed",
    "500",
    "502",
    "503",
    "504",
    "429",
    "temporarily unavailable",
    "每分钟最多访问",
    "抱歉",
    "rate limit",
)

_CALENDAR_EPOCH = date(1990, 12, 19)
_CALENDAR_CHUNK_YEARS = 20
_INDEX_PAGE_LIMIT = 10_000
_INDEX_BASIC_PAGE_LIMIT = 8_000
_INDUSTRY_PAGE_LIMIT = 10_000
_STOCK_DAILY_PAGE_LIMIT = 6_000

_INDEX_BASIC_MARKETS: tuple[str, ...] = ("SSE", "SZSE", "CSI", "BSE", "SW", "CNI")
_CORE_WEIGHT_INDEXES: tuple[str, ...] = (
    "000010.SH",
    "000016.SH",
    "000300.SH",
    "000510.SH",
    "000688.SH",
    "000852.SH",
    "000905.SH",
    "000906.SH",
    "932000.CSI",
)


def _read_tushare_secrets(secrets_path: str | Path) -> dict[str, str]:
    path = Path(secrets_path)
    if not path.is_file():
        return {}
    try:
        return load_secrets(str(path))
    except OSError:
        logger.debug("could not read secrets file %s", path)
        return {}


class TushareAdapter(SourceAdapter):
    """通过 Tushare Pro API 拉取 A 股基础档案、行情、指数、日历、ETF 日线、行业与权重数据。"""

    requests_per_second = 5.0

    _SUPPORTED_DATASETS = [
        "stock",
        "etf",
        "index",
        "index_basic",
        "industry",
        "index_weights",
        "calendar",
        "stock_basic",
        "fundamental",
        "daily_status",
        "corporate_actions",
    ]

    def __init__(
        self, token: str | None = None, secrets_path: str | Path = "config/.env"
    ) -> None:
        self._token = (token or "").strip()
        self._secrets_path = secrets_path

    def _resolve_token(self) -> str:
        """按显式入参 -> 环境变量 -> secrets 文件顺序懒加载 TUSHARE_TOKEN。"""
        if self._token:
            return self._token
        env_tok = os.environ.get("TUSHARE_TOKEN", "").strip()
        if env_tok:
            return env_tok
        return (
            _read_tushare_secrets(self._secrets_path).get("TUSHARE_TOKEN", "").strip()
        )

    def list_datasets(self) -> list[str]:
        return list(self._SUPPORTED_DATASETS)

    @staticmethod
    def _call_with_retry(fn, *args: Any, max_retries: int = 3, **kwargs: Any):
        """对瞬态网络抖动、50x 错误或分钟级频控执行退避重试。"""
        for attempt in range(max_retries + 1):
            try:
                return fn(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001
                msg = str(exc).lower()
                is_transient = isinstance(
                    exc, (ConnectionError, TimeoutError, OSError)
                ) or any(tok in msg for tok in _TRANSIENT_TOKENS)
                if not is_transient or attempt == max_retries:
                    raise
                is_rate_limit = ("每分钟" in str(exc)) or ("rate limit" in msg)
                wait = float(15 * (attempt + 1)) if is_rate_limit else float(2**attempt)
                logger.warning(
                    "tushare transient error (attempt %d/%d): %s — retrying in %.1fs",
                    attempt + 1,
                    max_retries,
                    exc,
                    wait,
                )
                time.sleep(wait)
        raise RuntimeError("unreachable")  # pragma: no cover

    def fetch(
        self,
        dataset: SourceDataset | str,
        trade_date: date,
        watermark: str | None = None,
    ) -> FetchResult:
        if dataset not in self._SUPPORTED_DATASETS:
            raise ValueError(f"unsupported dataset: {dataset!r}")

        import tushare as ts

        pro = ts.pro_api(self._resolve_token())
        date_str = trade_date.strftime("%Y%m%d")

        if dataset == "stock":
            df = self._call_with_retry(pro.daily, trade_date=date_str)
            df = self._enrich_stock_daily(pro, df, date_str)
        elif dataset == "etf":
            df = self._call_with_retry(pro.fund_daily, trade_date=date_str)
            df = self._enrich_etf_daily(pro, df, date_str)
        elif dataset == "index":
            df = self._fetch_index_daily(pro, date_str)
        elif dataset == "index_basic":
            df = self._fetch_index_basic(pro)
        elif dataset == "industry":
            df = self._fetch_industry(pro)
        elif dataset == "index_weights":
            df = self._fetch_index_weights(pro, date_str)
        elif dataset == "calendar":
            df = self._fetch_calendar(pro, trade_date)
        elif dataset == "stock_basic":
            df = self._fetch_stock_basic(pro)
        elif dataset == "fundamental":
            df = self._call_with_retry(
                pro.daily_basic,
                trade_date=date_str,
                fields=(
                    "ts_code,trade_date,close,turnover_rate,volume_ratio,"
                    "pe,pe_ttm,pb,ps,ps_ttm,dv_ratio,dv_ttm,"
                    "total_share,float_share,free_share,total_mv,circ_mv"
                ),
            )
        elif dataset == "corporate_actions":
            df = self._call_with_retry(pro.dividend, ex_date=date_str)
        elif dataset == "daily_status":
            df = self._fetch_daily_status(pro, date_str)
        else:  # pragma: no cover
            raise ValueError(f"unsupported dataset: {dataset!r}")

        if df is None:
            df = pd.DataFrame()

        return FetchResult(
            df=df,
            source="tushare",
            dataset=dataset,
            trade_date=trade_date,
            row_count=len(df),
            watermark=date_str,
        )

    def fetch_stock_daily_range(
        self,
        start_date: date,
        end_date: date,
        *,
        sleep_seconds: float = 0.0,
        chunk_days: int = 30,
        page_limit: int = _STOCK_DAILY_PAGE_LIMIT,
    ) -> pd.DataFrame:
        """按日期窗口分页拉取 Tushare ``pro.daily`` 全量个股日线原始记录。"""
        if start_date > end_date:
            raise ValueError(f"start_date {start_date} > end_date {end_date}")
        if chunk_days < 1 or page_limit < 1:
            raise ValueError("chunk_days and page_limit must be positive")

        import tushare as ts

        pro = ts.pro_api(self._resolve_token())
        frames: list[pd.DataFrame] = []
        cur_start = start_date
        while cur_start <= end_date:
            cur_end = min(end_date, cur_start + timedelta(days=chunk_days - 1))
            s_str = cur_start.strftime("%Y%m%d")
            e_str = cur_end.strftime("%Y%m%d")
            offset = 0
            while True:
                part = self._call_with_retry(
                    pro.daily,
                    start_date=s_str,
                    end_date=e_str,
                    limit=page_limit,
                    offset=offset,
                )
                if not isinstance(part, pd.DataFrame) or part.empty:
                    break
                frames.append(part)
                if len(part) < page_limit:
                    break
                offset += page_limit
                if sleep_seconds > 0:
                    time.sleep(sleep_seconds)
            cur_start = cur_end + timedelta(days=1)
            if cur_start <= end_date and sleep_seconds > 0:
                time.sleep(sleep_seconds)

        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        dedup_cols = [c for c in ("ts_code", "trade_date") if c in merged.columns]
        if dedup_cols:
            merged = merged.drop_duplicates(subset=dedup_cols, keep="first")
            sort_cols = [c for c in ("trade_date", "ts_code") if c in merged.columns]
            if sort_cols:
                merged = merged.sort_values(sort_cols, kind="mergesort")
        return merged.reset_index(drop=True)

    def fetch_corporate_actions_by_tickers(
        self,
        tickers: Sequence[str],
        *,
        sleep_seconds: float = 0.0,
    ) -> pd.DataFrame:
        """按标的代码逐只拉取 Tushare ``pro.dividend`` 全历史原始记录。"""
        import tushare as ts

        unique_tickers: list[str] = []
        seen: set[str] = set()
        for raw in tickers:
            t = str(raw).strip()
            if t and t not in seen:
                seen.add(t)
                unique_tickers.append(t)
        if not unique_tickers:
            return pd.DataFrame()

        pro = ts.pro_api(self._resolve_token())
        frames: list[pd.DataFrame] = []
        for idx, ticker in enumerate(unique_tickers):
            if idx > 0 and sleep_seconds > 0:
                time.sleep(sleep_seconds)
            part = self._call_with_retry(pro.dividend, ts_code=ticker)
            if isinstance(part, pd.DataFrame) and not part.empty:
                frames.append(part)
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    def _fetch_calendar(self, pro, trade_date: date) -> pd.DataFrame:
        end_date = date(max(trade_date.year + 1, date.today().year + 1), 12, 31)
        frames: list[pd.DataFrame] = []
        cur_start = _CALENDAR_EPOCH
        while cur_start <= end_date:
            chunk_end_year = min(
                end_date.year, cur_start.year + _CALENDAR_CHUNK_YEARS - 1
            )
            chunk_end = min(end_date, date(chunk_end_year, 12, 31))
            part = self._call_with_retry(
                pro.trade_cal,
                exchange="SSE",
                is_open="1",
                start_date=cur_start.strftime("%Y%m%d"),
                end_date=chunk_end.strftime("%Y%m%d"),
            )
            if isinstance(part, pd.DataFrame) and not part.empty:
                frames.append(part)
            if chunk_end >= end_date:
                break
            cur_start = date(chunk_end.year + 1, 1, 1)
        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        if "cal_date" in merged.columns:
            merged = merged.drop_duplicates(subset=["cal_date"]).sort_values("cal_date")
        return merged.reset_index(drop=True)

    def _fetch_index_daily(self, pro, date_str: str) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        offset = 0
        while True:
            part = self._call_with_retry(
                pro.index_daily,
                trade_date=date_str,
                limit=_INDEX_PAGE_LIMIT,
                offset=offset,
            )
            if not isinstance(part, pd.DataFrame) or part.empty:
                break
            frames.append(part)
            if len(part) < _INDEX_PAGE_LIMIT:
                break
            offset += _INDEX_PAGE_LIMIT
        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        dedup_cols = [c for c in ("ts_code", "trade_date") if c in merged.columns]
        if dedup_cols:
            merged = merged.drop_duplicates(subset=dedup_cols, keep="first")
        return merged.reset_index(drop=True)

    def _fetch_index_basic(self, pro) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        for market in _INDEX_BASIC_MARKETS:
            offset = 0
            while True:
                part = self._call_with_retry(
                    pro.index_basic,
                    market=market,
                    limit=_INDEX_BASIC_PAGE_LIMIT,
                    offset=offset,
                )
                if not isinstance(part, pd.DataFrame) or part.empty:
                    break
                frames.append(part)
                if len(part) < _INDEX_BASIC_PAGE_LIMIT:
                    break
                offset += _INDEX_BASIC_PAGE_LIMIT
        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        if "ts_code" in merged.columns:
            merged = merged.drop_duplicates(subset=["ts_code"], keep="first")
        return merged.reset_index(drop=True)

    def _fetch_industry(self, pro) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        offset = 0
        while True:
            part = self._call_with_retry(
                pro.index_member_all,
                is_new="Y",
                limit=_INDUSTRY_PAGE_LIMIT,
                offset=offset,
            )
            if not isinstance(part, pd.DataFrame) or part.empty:
                break
            frames.append(part)
            if len(part) < _INDUSTRY_PAGE_LIMIT:
                break
            offset += _INDUSTRY_PAGE_LIMIT
        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        if "ts_code" in merged.columns:
            merged = merged.drop_duplicates(subset=["ts_code"], keep="first")
        return merged.reset_index(drop=True)

    def _fetch_index_weights(self, pro, date_str: str) -> pd.DataFrame:
        frames: list[pd.DataFrame] = []
        for idx_code in _CORE_WEIGHT_INDEXES:
            part = self._call_with_retry(
                pro.index_weight,
                index_code=idx_code,
                start_date=date_str,
                end_date=date_str,
            )
            if (
                (not isinstance(part, pd.DataFrame) or part.empty)
                and idx_code.startswith("000")
                and idx_code.endswith(".SH")
            ):
                alt_code = f"{idx_code[:-3]}.CSI"
                part = self._call_with_retry(
                    pro.index_weight,
                    index_code=alt_code,
                    start_date=date_str,
                    end_date=date_str,
                )
            if isinstance(part, pd.DataFrame) and not part.empty:
                frames.append(part)
        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        dedup_cols = [
            c for c in ("index_code", "con_code", "trade_date") if c in merged.columns
        ]
        if dedup_cols:
            merged = merged.drop_duplicates(subset=dedup_cols, keep="first")
        return merged.reset_index(drop=True)

    def _fetch_stock_basic(self, pro) -> pd.DataFrame:
        fields = (
            "ts_code,symbol,name,area,industry,market,exchange,"
            "list_status,list_date,delist_date,is_hs"
        )
        frames: list[pd.DataFrame] = []
        for status in ("L", "D", "P"):
            part = self._call_with_retry(
                pro.stock_basic, exchange="", list_status=status, fields=fields
            )
            if isinstance(part, pd.DataFrame) and not part.empty:
                frames.append(part)
        if not frames:
            return pd.DataFrame()
        merged = pd.concat(frames, ignore_index=True)
        if "ts_code" in merged.columns:
            merged = merged.drop_duplicates(subset=["ts_code"], keep="first")
        return merged.reset_index(drop=True)

    def _fetch_daily_status(self, pro, date_str: str) -> pd.DataFrame:
        lim = self._call_with_retry(pro.stk_limit, trade_date=date_str)
        daily = self._call_with_retry(pro.daily, trade_date=date_str)
        lim_df = lim.copy() if isinstance(lim, pd.DataFrame) else pd.DataFrame()
        day_df = daily.copy() if isinstance(daily, pd.DataFrame) else pd.DataFrame()

        if lim_df.empty and day_df.empty:
            return pd.DataFrame()

        if not lim_df.empty and not day_df.empty:
            day_cols = [
                c
                for c in ("ts_code", "pre_close", "high", "low", "close")
                if c in day_df.columns
            ]
            out = lim_df.merge(
                day_df[day_cols].drop_duplicates("ts_code"),
                on="ts_code",
                how="outer",
            )
        elif not lim_df.empty:
            out = lim_df
        else:
            out = day_df

        if "trade_date" not in out.columns:
            out["trade_date"] = date_str
        else:
            out["trade_date"] = out["trade_date"].fillna(date_str)

        try:
            susp = self._call_with_retry(pro.suspend_d, trade_date=date_str)
            if (
                isinstance(susp, pd.DataFrame)
                and not susp.empty
                and "ts_code" in susp.columns
            ):
                if "suspend_type" in susp.columns:
                    susp = susp[susp["suspend_type"].astype(str).str.upper() == "S"]
                halted = set(susp["ts_code"].astype(str))
                out["is_suspend"] = out["ts_code"].astype(str).isin(halted)
        except Exception as exc:  # noqa: BLE001
            logger.debug("tushare suspend_d unavailable for %s: %s", date_str, exc)

        try:
            div = self._call_with_retry(pro.dividend, ex_date=date_str)
            if (
                isinstance(div, pd.DataFrame)
                and not div.empty
                and "ts_code" in div.columns
            ):
                if "div_proc" in div.columns:
                    div = div[div["div_proc"].astype(str) == "实施"]
                xr_codes = set(div["ts_code"].astype(str))
                out["is_xr"] = out["ts_code"].astype(str).isin(xr_codes)
        except Exception as exc:  # noqa: BLE001
            logger.debug("tushare dividend unavailable for %s: %s", date_str, exc)

        return out

    @classmethod
    def _enrich_etf_daily(
        cls, pro, df: pd.DataFrame | None, date_str: str
    ) -> pd.DataFrame:
        """补充同日 ETF 复权因子（接口不可用或无数据时安全跳过）。"""
        if df is None or not isinstance(df, pd.DataFrame) or df.empty:
            return pd.DataFrame()
        if "ts_code" not in df.columns:
            return df
        out = df.copy()
        try:
            adj = cls._call_with_retry(pro.fund_adj, trade_date=date_str)
            if (
                isinstance(adj, pd.DataFrame)
                and not adj.empty
                and {"ts_code", "adj_factor"} <= set(adj.columns)
            ):
                adj_sub = adj[["ts_code", "adj_factor"]].drop_duplicates("ts_code")
                out = out.merge(adj_sub, on="ts_code", how="left")
        except Exception as exc:  # noqa: BLE001
            logger.debug("tushare fund_adj unavailable for %s: %s", date_str, exc)
        return out

    @classmethod
    def _enrich_stock_daily(
        cls, pro, df: pd.DataFrame | None, date_str: str
    ) -> pd.DataFrame:
        """补充同日复权因子与停牌标记（接口不可用或无数据时安全跳过）。"""
        if df is None or not isinstance(df, pd.DataFrame) or df.empty:
            return pd.DataFrame()
        if "ts_code" not in df.columns:
            return df
        out = df.copy()
        try:
            adj = cls._call_with_retry(pro.adj_factor, trade_date=date_str)
            if (
                isinstance(adj, pd.DataFrame)
                and not adj.empty
                and {"ts_code", "adj_factor"} <= set(adj.columns)
            ):
                adj_sub = adj[["ts_code", "adj_factor"]].drop_duplicates("ts_code")
                out = out.merge(adj_sub, on="ts_code", how="left")
        except Exception as exc:  # noqa: BLE001
            logger.debug("tushare adj_factor unavailable for %s: %s", date_str, exc)

        try:
            susp = cls._call_with_retry(pro.suspend_d, trade_date=date_str)
            if (
                isinstance(susp, pd.DataFrame)
                and not susp.empty
                and "ts_code" in susp.columns
            ):
                if "suspend_type" in susp.columns:
                    susp = susp[susp["suspend_type"].astype(str).str.upper() == "S"]
                halted = set(susp["ts_code"].astype(str))
                out["suspend_d"] = (
                    out["ts_code"].astype(str).isin(halted).map({True: "S", False: " "})
                )
        except Exception as exc:  # noqa: BLE001
            logger.debug("tushare suspend_d unavailable for %s: %s", date_str, exc)
        return out
