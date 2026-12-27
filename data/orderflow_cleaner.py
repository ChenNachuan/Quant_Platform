"""QDC ``cn_tick_l2`` 原始 L2 CSV → 标准化 ``orderflow_engine`` 事件流与十档快照清洗器。

职责边界：
- 将沪深两市（SZE / SSE）的原始差异挡在清洗层，输出统一 ``Event`` Schema 与定点十档快照；
- 市场规则全部收口在 ``MARKET_CONFIG``，为未来期货/期权逐笔扩展预留配置位；
- 价格保持万分之一元定点 ``int64``，时间戳统一为 ``HHMMSSmmm × 10^6`` 纳秒 ``int64``；
- 输出 DataFrame 严格对齐 ``data/storage_schema.py`` 中的
  ``cn_stock_orderflow_events`` 与 ``cn_stock_orderflow_snapshots``。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from data.orderflow_constants import (
    EVENT_ADD,
    EVENT_CANCEL,
    EVENT_EXECUTE,
    NS_PER_MS,
    SIDE_BUY,
    SIDE_SELL,
    SIDE_UNKNOWN,
)

# 配置化市场规则（多资产扩展口子）
MARKET_CONFIG: dict[str, dict[str, Any]] = {
    "cn_stock_sze": {
        "price_scale": 10_000,
        "sessions": [
            {"type": "auction", "start": "09:15", "end": "09:30"},
            {"type": "continuous", "start": "09:30", "end": "14:57"},
            {"type": "auction", "start": "14:57", "end": "15:00"},
        ],
        "cancel_in_trade_stream": True,
        "shared_appl_seq": True,
        "limit_order_kinds": ("0", "2"),
        "best_price_order_kinds": ("U",),
        "market_order_kinds": ("1",),
        "trade_exec_codes": ("0", "F"),
        "trade_cancel_codes": ("C", "4"),
    },
    "cn_stock_sse": {
        "price_scale": 10_000,
        "sessions": [
            {"type": "auction", "start": "09:15", "end": "09:30"},
            {"type": "continuous", "start": "09:30", "end": "14:57"},
            {"type": "auction", "start": "14:57", "end": "15:00"},
        ],
        "cancel_in_trade_stream": False,
        "shared_appl_seq": False,
        "add_order_kinds": ("A",),
        "cancel_order_kinds": ("D",),
        "status_order_kinds": ("S",),
    },
    # 预留期货结构位（未来按交易所补充对应 cleaner）：
    # "cn_futures_shfe": {
    #     "price_scale": 1,
    #     "sessions": [
    #         {"type": "night", "start": "21:00", "end": "23:00"},
    #         {"type": "auction", "start": "08:55", "end": "09:00"},
    #         {"type": "continuous", "start": "09:00", "end": "15:00"},
    #     ],
    #     "cancel_in_trade_stream": False,
    #     "shared_appl_seq": True,
    # },
}

# 列名别名兼容（覆盖 QDC 2025 实测列名与历史文档列名）
_COL_ALIASES: dict[str, tuple[str, ...]] = {
    "time": ("时间",),
    "order_seq": ("交易所委托号",),
    "order_kind": ("委托类型",),
    "order_side": ("委托代码",),
    "order_price": ("委托价格",),
    "order_vol": ("委托数量",),
    "trade_seq": ("成交编号",),
    "trade_code": ("成交代码",),
    "trade_price": ("成交价格",),
    "trade_vol": ("成交数量",),
    "ask_seq": ("叫卖序号", "卖序号"),
    "bid_seq": ("叫买序号", "买序号"),
    "bs_flag": ("BS标志",),
    "channel": ("频道代码", "频道"),
    "last_price": ("成交价",),
}

TRADES_COLUMNS: tuple[str, ...] = (
    "ticker",
    "trade_date",
    "exchange_trade_key",
    "timestamp",
    "price",
    "volume",
    "aggressor_side",
    "side_source",
    "quality_flag",
)

EVENTS_COLUMNS: tuple[str, ...] = (
    "ticker",
    "trade_date",
    "timestamp",
    "seq",
    "order_id",
    "price",
    "volume",
    "event_type",
    "side",
    "quality_flag",
)

SNAPSHOT_BOOK_COLUMNS: tuple[str, ...] = tuple(
    col
    for lvl in range(1, 11)
    for col in (
        f"bid_price_{lvl}",
        f"bid_volume_{lvl}",
        f"ask_price_{lvl}",
        f"ask_volume_{lvl}",
    )
)

SNAPSHOTS_COLUMNS: tuple[str, ...] = (
    "ticker",
    "trade_date",
    "timestamp",
    "last_price",
    *SNAPSHOT_BOOK_COLUMNS,
    "quality_flag",
)


@dataclass
class CleaningStats:
    """单只标的清洗统计，便于监控过滤比例与排查异常。"""

    ticker: str
    trade_date: date
    market: str
    raw_orders: int = 0
    raw_trades: int = 0
    raw_snapshots: int = 0
    output_events: int = 0
    output_trades: int = 0
    output_snapshots: int = 0
    converted_best_price_orders: int = 0
    dropped_best_price_empty: int = 0
    dropped_market_orders: int = 0
    dropped_status_records: int = 0
    dropped_invalid_rows: int = 0


def resolve_market_key(ticker: str) -> str:
    """根据标的后缀映射 MARKET_CONFIG 键名。"""
    upper = ticker.strip().upper()
    if upper.endswith(".SZ"):
        return "cn_stock_sze"
    if upper.endswith(".SH"):
        return "cn_stock_sse"
    raise ValueError(f"Unsupported ticker exchange for orderflow cleaner: {ticker!r}")


def _pick_col(df: pd.DataFrame, canonical: str) -> str:
    for cand in _COL_ALIASES[canonical]:
        if cand in df.columns:
            return cand
    raise KeyError(
        f"Missing required column for {canonical!r}; tried {_COL_ALIASES[canonical]}, "
        f"available={list(df.columns)}"
    )


def _read_l2_csv(path: Path, encoding: str = "gb18030") -> pd.DataFrame:
    """读取 GB18030 L2 CSV，强制字符串保真并过滤尾部空行。"""
    df = pd.read_csv(
        path,
        encoding=encoding,
        dtype=str,
        keep_default_na=False,
        low_memory=False,
    )
    # 剔除 CSV 尾逗号产生的空列名
    df = df.loc[:, [c for c in df.columns if c.strip() != ""]]
    if "时间" in df.columns:
        valid_mask = df["时间"].str.strip() != ""
        df = df.loc[valid_mask].reset_index(drop=True)
    return df


def _to_int64(series: pd.Series, default: int = 0) -> np.ndarray:
    """将数字或数字字符串列转为 int64 数组，空串/非法值回退 default。"""
    if pd.api.types.is_numeric_dtype(series):
        num = pd.to_numeric(series, errors="coerce")
    else:
        num = pd.to_numeric(series.astype(str).str.strip(), errors="coerce")
    return num.fillna(default).astype(np.int64).to_numpy(copy=False)


def _parse_side(series: pd.Series) -> np.ndarray:
    """映射买卖方向字符串：'B'/'1' -> +1，'S'/'2' -> -1，其余 -> 0。"""
    s = series.str.strip().str.upper()
    out = np.full(len(s), SIDE_UNKNOWN, dtype=np.int64)
    out[s.isin(("B", "1")).to_numpy()] = SIDE_BUY
    out[s.isin(("S", "2")).to_numpy()] = SIDE_SELL
    return out


def clean_snapshots_df(
    snap_raw: pd.DataFrame,
    ticker: str,
    trade_date: date,
) -> pd.DataFrame:
    """将原始 ``行情.csv`` 转为精简定点整数十档快照表。"""
    if snap_raw.empty:
        return pd.DataFrame(columns=SNAPSHOTS_COLUMNS)

    time_col = _pick_col(snap_raw, "time")
    last_col = _pick_col(snap_raw, "last_price")

    ts = _to_int64(snap_raw[time_col]) * NS_PER_MS
    valid = ts > 0
    if not np.any(valid):
        return pd.DataFrame(columns=SNAPSHOTS_COLUMNS)

    sub = snap_raw.loc[valid]
    data: dict[str, Any] = {
        "ticker": ticker,
        "trade_date": trade_date,
        "timestamp": ts[valid],
        "last_price": np.maximum(_to_int64(sub[last_col]), 0),
    }

    for lvl in range(1, 11):
        bp_col = f"申买价{lvl}"
        bv_col = f"申买量{lvl}"
        ap_col = f"申卖价{lvl}"
        av_col = f"申卖量{lvl}"
        data[f"bid_price_{lvl}"] = (
            np.maximum(_to_int64(sub[bp_col]), 0)
            if bp_col in sub.columns
            else np.zeros(len(sub), dtype=np.int64)
        )
        data[f"bid_volume_{lvl}"] = (
            np.maximum(_to_int64(sub[bv_col]), 0)
            if bv_col in sub.columns
            else np.zeros(len(sub), dtype=np.int64)
        )
        data[f"ask_price_{lvl}"] = (
            np.maximum(_to_int64(sub[ap_col]), 0)
            if ap_col in sub.columns
            else np.zeros(len(sub), dtype=np.int64)
        )
        data[f"ask_volume_{lvl}"] = (
            np.maximum(_to_int64(sub[av_col]), 0)
            if av_col in sub.columns
            else np.zeros(len(sub), dtype=np.int64)
        )

    data["quality_flag"] = np.zeros(len(sub), dtype=np.int64)
    df = pd.DataFrame(data, columns=SNAPSHOTS_COLUMNS)
    df = (
        df.sort_values("timestamp", kind="mergesort")
        .drop_duplicates(subset=["timestamp"], keep="last")
        .reset_index(drop=True)
    )
    return df


def _lookup_best_price(
    order_ts: np.ndarray,
    order_side: np.ndarray,
    snap_df: pd.DataFrame,
) -> np.ndarray:
    """为深市 'U'（本方最优）委托查询最近一帧快照的同侧最优价。"""
    if snap_df.empty or len(order_ts) == 0:
        return np.zeros(len(order_ts), dtype=np.int64)

    snap_ts = snap_df["timestamp"].to_numpy(dtype=np.int64, copy=False)
    snap_bid1 = snap_df["bid_price_1"].to_numpy(dtype=np.int64, copy=False)
    snap_ask1 = snap_df["ask_price_1"].to_numpy(dtype=np.int64, copy=False)

    idx = np.searchsorted(snap_ts, order_ts, side="right") - 1
    prices = np.zeros(len(order_ts), dtype=np.int64)
    valid = idx >= 0
    if not np.any(valid):
        return prices

    buy_mask = valid & (order_side == SIDE_BUY)
    sell_mask = valid & (order_side == SIDE_SELL)
    if np.any(buy_mask):
        prices[buy_mask] = snap_bid1[idx[buy_mask]]
    if np.any(sell_mask):
        prices[sell_mask] = snap_ask1[idx[sell_mask]]
    return prices


def _clean_sze(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    snap_df: pd.DataFrame,
    ticker: str,
    trade_date: date,
    cfg: dict[str, Any],
    stats: CleaningStats,
) -> pd.DataFrame:
    """深交所（SZE）清洗：委托表出 ADD（含 'U' 转限价），成交表分派 EXECUTE(0) 与 CANCEL(C)。"""
    parts: list[dict[str, np.ndarray]] = []

    # 1) 逐笔委托表
    valid_add_id_chunks: list[np.ndarray] = []
    if not orders_raw.empty:
        ts = _to_int64(orders_raw[_pick_col(orders_raw, "time")]) * NS_PER_MS
        seq = _to_int64(orders_raw[_pick_col(orders_raw, "order_seq")])
        kind = orders_raw[_pick_col(orders_raw, "order_kind")].str.strip().str.upper()
        side = _parse_side(orders_raw[_pick_col(orders_raw, "order_side")])
        price = _to_int64(orders_raw[_pick_col(orders_raw, "order_price")])
        vol = _to_int64(orders_raw[_pick_col(orders_raw, "order_vol")])

        is_limit = kind.isin(cfg["limit_order_kinds"]).to_numpy()
        is_best = kind.isin(cfg["best_price_order_kinds"]).to_numpy()
        is_mkt = kind.isin(cfg["market_order_kinds"]).to_numpy()
        stats.dropped_market_orders += int(np.sum(is_mkt))

        valid_base = (ts > 0) & (seq > 0) & (vol > 0) & (side != SIDE_UNKNOWN)

        # 常规限价单
        lim_mask = is_limit & valid_base & (price > 0)
        stats.dropped_invalid_rows += int(np.sum(is_limit & ~lim_mask))
        if np.any(lim_mask):
            n = int(np.sum(lim_mask))
            valid_add_id_chunks.append(seq[lim_mask])
            parts.append(
                {
                    "timestamp": ts[lim_mask],
                    "seq": seq[lim_mask],
                    "order_id": seq[lim_mask],
                    "price": price[lim_mask],
                    "volume": vol[lim_mask],
                    "event_type": np.full(n, EVENT_ADD, dtype=np.int64),
                    "side": side[lim_mask],
                    "_sub": np.zeros(n, dtype=np.int64),
                }
            )

        # 本方最优委托 'U' → 查上一帧十档快照同侧最优价转限价
        best_cand = is_best & valid_base
        if np.any(best_cand):
            best_ts = ts[best_cand]
            best_side = side[best_cand]
            filled_price = _lookup_best_price(best_ts, best_side, snap_df)
            ok = filled_price > 0
            stats.converted_best_price_orders += int(np.sum(ok))
            stats.dropped_best_price_empty += int(np.sum(~ok))
            if np.any(ok):
                n = int(np.sum(ok))
                best_ids = seq[best_cand][ok]
                valid_add_id_chunks.append(best_ids)
                parts.append(
                    {
                        "timestamp": best_ts[ok],
                        "seq": best_ids,
                        "order_id": best_ids,
                        "price": filled_price[ok],
                        "volume": vol[best_cand][ok],
                        "event_type": np.full(n, EVENT_ADD, dtype=np.int64),
                        "side": best_side[ok],
                        "_sub": np.zeros(n, dtype=np.int64),
                    }
                )

    valid_add_ids = (
        np.concatenate(valid_add_id_chunks)
        if valid_add_id_chunks
        else np.empty(0, dtype=np.int64)
    )

    # 2) 逐笔成交表（含成交 '0' 与撤单 'C'）
    # 仅保留作用于已入簿 ADD 委托号的事件，避免被忽略的市价单 ('1') 残留 pending_trade 或触发无效撤单
    if not trades_raw.empty and len(valid_add_ids) > 0:
        ts = _to_int64(trades_raw[_pick_col(trades_raw, "time")]) * NS_PER_MS
        seq = _to_int64(trades_raw[_pick_col(trades_raw, "trade_seq")])
        code = trades_raw[_pick_col(trades_raw, "trade_code")].str.strip().str.upper()
        price = _to_int64(trades_raw[_pick_col(trades_raw, "trade_price")])
        vol = _to_int64(trades_raw[_pick_col(trades_raw, "trade_vol")])
        bid_oid = _to_int64(trades_raw[_pick_col(trades_raw, "bid_seq")])
        ask_oid = _to_int64(trades_raw[_pick_col(trades_raw, "ask_seq")])

        base_ok = (ts > 0) & (seq > 0) & (vol > 0)
        is_exec = code.isin(cfg["trade_exec_codes"]).to_numpy() & base_ok
        is_cancel = code.isin(cfg["trade_cancel_codes"]).to_numpy() & base_ok
        bid_known = (bid_oid > 0) & np.isin(bid_oid, valid_add_ids)
        ask_known = (ask_oid > 0) & np.isin(ask_oid, valid_add_ids)

        # 真实成交：按买/卖已知委托号拆成两条 EXECUTE
        exec_bid = is_exec & bid_known
        if np.any(exec_bid):
            n = int(np.sum(exec_bid))
            parts.append(
                {
                    "timestamp": ts[exec_bid],
                    "seq": seq[exec_bid],
                    "order_id": bid_oid[exec_bid],
                    "price": np.maximum(price[exec_bid], 0),
                    "volume": vol[exec_bid],
                    "event_type": np.full(n, EVENT_EXECUTE, dtype=np.int64),
                    "side": np.full(n, SIDE_BUY, dtype=np.int64),
                    "_sub": np.full(n, 1, dtype=np.int64),
                }
            )
        exec_ask = is_exec & ask_known
        if np.any(exec_ask):
            n = int(np.sum(exec_ask))
            parts.append(
                {
                    "timestamp": ts[exec_ask],
                    "seq": seq[exec_ask],
                    "order_id": ask_oid[exec_ask],
                    "price": np.maximum(price[exec_ask], 0),
                    "volume": vol[exec_ask],
                    "event_type": np.full(n, EVENT_EXECUTE, dtype=np.int64),
                    "side": np.full(n, SIDE_SELL, dtype=np.int64),
                    "_sub": np.full(n, 2, dtype=np.int64),
                }
            )

        # 撤单：非零且已入簿的买/卖序号各自生成 CANCEL（对齐 SZEOrderBook::DoOnOrderDel）
        can_bid = is_cancel & bid_known
        if np.any(can_bid):
            n = int(np.sum(can_bid))
            parts.append(
                {
                    "timestamp": ts[can_bid],
                    "seq": seq[can_bid],
                    "order_id": bid_oid[can_bid],
                    "price": np.zeros(n, dtype=np.int64),
                    "volume": vol[can_bid],
                    "event_type": np.full(n, EVENT_CANCEL, dtype=np.int64),
                    "side": np.full(n, SIDE_BUY, dtype=np.int64),
                    "_sub": np.full(n, 3, dtype=np.int64),
                }
            )
        can_ask = is_cancel & ask_known
        if np.any(can_ask):
            n = int(np.sum(can_ask))
            parts.append(
                {
                    "timestamp": ts[can_ask],
                    "seq": seq[can_ask],
                    "order_id": ask_oid[can_ask],
                    "price": np.zeros(n, dtype=np.int64),
                    "volume": vol[can_ask],
                    "event_type": np.full(n, EVENT_CANCEL, dtype=np.int64),
                    "side": np.full(n, SIDE_SELL, dtype=np.int64),
                    "_sub": np.full(n, 4, dtype=np.int64),
                }
            )

    if not parts:
        return pd.DataFrame(columns=EVENTS_COLUMNS)

    merged = {k: np.concatenate([p[k] for p in parts]) for k in parts[0]}
    df = pd.DataFrame(merged)
    df = df.sort_values(["seq", "_sub"], kind="mergesort").reset_index(drop=True)
    df = df.drop(columns=["_sub"])
    df.insert(0, "trade_date", trade_date)
    df.insert(0, "ticker", ticker)
    df["quality_flag"] = np.zeros(len(df), dtype=np.int64)
    return df[list(EVENTS_COLUMNS)]


def _clean_sse(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    ticker: str,
    trade_date: date,
    cfg: dict[str, Any],
    stats: CleaningStats,
) -> pd.DataFrame:
    """上交所（SSE）清洗：委托表分派 ADD(A)/CANCEL(D)/忽略(S)，成交表全量拆双边 EXECUTE。

    注：实测 SSE 2025 数据中，委托号与成交编号不在同一单调序列且撤单复用原委托号，
    因此按 ``(timestamp, _prio, _row_idx, _sub)`` 稳定归并，并生成单调 ``seq``（1..N）。
    """
    parts: list[dict[str, np.ndarray]] = []

    # 1) 逐笔委托表
    valid_add_ids = np.empty(0, dtype=np.int64)
    if not orders_raw.empty:
        ts = _to_int64(orders_raw[_pick_col(orders_raw, "time")]) * NS_PER_MS
        oid = _to_int64(orders_raw[_pick_col(orders_raw, "order_seq")])
        kind = orders_raw[_pick_col(orders_raw, "order_kind")].str.strip().str.upper()
        side = _parse_side(orders_raw[_pick_col(orders_raw, "order_side")])
        price = _to_int64(orders_raw[_pick_col(orders_raw, "order_price")])
        vol = _to_int64(orders_raw[_pick_col(orders_raw, "order_vol")])
        row_idx = np.arange(len(orders_raw), dtype=np.int64)

        is_status = kind.isin(cfg["status_order_kinds"]).to_numpy()
        stats.dropped_status_records += int(np.sum(is_status))

        base_ok = (ts > 0) & (oid > 0) & (vol > 0) & (side != SIDE_UNKNOWN)
        is_add = kind.isin(cfg["add_order_kinds"]).to_numpy() & base_ok & (price > 0)
        is_cancel = kind.isin(cfg["cancel_order_kinds"]).to_numpy() & base_ok

        if np.any(is_add):
            n = int(np.sum(is_add))
            valid_add_ids = oid[is_add]
            parts.append(
                {
                    "timestamp": ts[is_add],
                    "order_id": valid_add_ids,
                    "price": price[is_add],
                    "volume": vol[is_add],
                    "event_type": np.full(n, EVENT_ADD, dtype=np.int64),
                    "side": side[is_add],
                    "_prio": np.zeros(n, dtype=np.int64),
                    "_row_idx": row_idx[is_add],
                    "_sub": np.zeros(n, dtype=np.int64),
                }
            )

        if np.any(is_cancel) and len(valid_add_ids) > 0:
            can_mask = is_cancel & np.isin(oid, valid_add_ids)
            if np.any(can_mask):
                n = int(np.sum(can_mask))
                parts.append(
                    {
                        "timestamp": ts[can_mask],
                        "order_id": oid[can_mask],
                        "price": np.zeros(n, dtype=np.int64),
                        "volume": vol[can_mask],
                        "event_type": np.full(n, EVENT_CANCEL, dtype=np.int64),
                        "side": side[can_mask],
                        "_prio": np.full(n, 2, dtype=np.int64),
                        "_row_idx": row_idx[can_mask],
                        "_sub": np.full(n, 3, dtype=np.int64),
                    }
                )

    # 2) 逐笔成交表（SSE 仅含真成交）
    # SSE 协议规则：
    # - 开盘集合竞价 (< 09:30:00)：双边均在簿上，按已知委托号拆双边 EXECUTE；
    # - 连续竞价 (>= 09:30:00)：主动方立即成交部分不出 'A'（或仅剩余量出 'A'），
    #   仅被动挂单方（BS=='B' 扣卖方 ask，BS=='S' 扣买方 bid）需要扣减订单簿！
    if not trades_raw.empty and len(valid_add_ids) > 0:
        ts = _to_int64(trades_raw[_pick_col(trades_raw, "time")]) * NS_PER_MS
        price = _to_int64(trades_raw[_pick_col(trades_raw, "trade_price")])
        vol = _to_int64(trades_raw[_pick_col(trades_raw, "trade_vol")])
        bid_oid = _to_int64(trades_raw[_pick_col(trades_raw, "bid_seq")])
        ask_oid = _to_int64(trades_raw[_pick_col(trades_raw, "ask_seq")])
        bs_col = (
            _pick_col(trades_raw, "bs_flag") if "BS标志" in trades_raw.columns else None
        )
        bs_arr = (
            trades_raw[bs_col].str.strip().str.upper().to_numpy()
            if bs_col is not None
            else np.full(len(trades_raw), "", dtype=object)
        )
        row_idx = np.arange(len(trades_raw), dtype=np.int64)

        open_cont_ns = 93_000_000 * NS_PER_MS
        is_auction = ts < open_cont_ns
        base_ok = (ts > 0) & (vol > 0)
        bid_known = (bid_oid > 0) & np.isin(bid_oid, valid_add_ids)
        ask_known = (ask_oid > 0) & np.isin(ask_oid, valid_add_ids)

        # 集合竞价双边扣减；连续竞价仅扣被动方（BS=='S' -> 买方被动；BS=='B' -> 卖方被动）
        exec_bid = base_ok & bid_known & (is_auction | (bs_arr == "S") | (bs_arr == ""))
        exec_ask = base_ok & ask_known & (is_auction | (bs_arr == "B") | (bs_arr == ""))

        if np.any(exec_bid):
            n = int(np.sum(exec_bid))
            parts.append(
                {
                    "timestamp": ts[exec_bid],
                    "order_id": bid_oid[exec_bid],
                    "price": np.maximum(price[exec_bid], 0),
                    "volume": vol[exec_bid],
                    "event_type": np.full(n, EVENT_EXECUTE, dtype=np.int64),
                    "side": np.full(n, SIDE_BUY, dtype=np.int64),
                    "_prio": np.full(n, 1, dtype=np.int64),
                    "_row_idx": row_idx[exec_bid],
                    "_sub": np.full(n, 1, dtype=np.int64),
                }
            )
        if np.any(exec_ask):
            n = int(np.sum(exec_ask))
            parts.append(
                {
                    "timestamp": ts[exec_ask],
                    "order_id": ask_oid[exec_ask],
                    "price": np.maximum(price[exec_ask], 0),
                    "volume": vol[exec_ask],
                    "event_type": np.full(n, EVENT_EXECUTE, dtype=np.int64),
                    "side": np.full(n, SIDE_SELL, dtype=np.int64),
                    "_prio": np.full(n, 1, dtype=np.int64),
                    "_row_idx": row_idx[exec_ask],
                    "_sub": np.full(n, 2, dtype=np.int64),
                }
            )

    if not parts:
        return pd.DataFrame(columns=EVENTS_COLUMNS)

    merged = {k: np.concatenate([p[k] for p in parts]) for k in parts[0]}
    df = pd.DataFrame(merged)
    df = df.sort_values(
        ["timestamp", "_prio", "_row_idx", "_sub"], kind="mergesort"
    ).reset_index(drop=True)
    df = df.drop(columns=["_prio", "_row_idx", "_sub"])
    df.insert(1, "seq", np.arange(1, len(df) + 1, dtype=np.int64))
    df.insert(0, "trade_date", trade_date)
    df.insert(0, "ticker", ticker)
    df["quality_flag"] = np.zeros(len(df), dtype=np.int64)
    return df[list(EVENTS_COLUMNS)]


def clean_ticker_frames(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    snapshots_raw: pd.DataFrame,
    *,
    ticker: str,
    trade_date: date,
    market: str | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, CleaningStats]:
    """从三张原始 DataFrame 清洗生成 ``(events_df, snapshots_df, stats)``。"""
    market_key = market or resolve_market_key(ticker)
    if market_key not in MARKET_CONFIG:
        raise ValueError(f"Unknown market config key: {market_key!r}")
    cfg = MARKET_CONFIG[market_key]

    stats = CleaningStats(
        ticker=ticker,
        trade_date=trade_date,
        market=market_key,
        raw_orders=len(orders_raw),
        raw_trades=len(trades_raw),
        raw_snapshots=len(snapshots_raw),
    )

    snap_df = clean_snapshots_df(snapshots_raw, ticker=ticker, trade_date=trade_date)
    if cfg["cancel_in_trade_stream"]:
        events_df = _clean_sze(
            orders_raw, trades_raw, snap_df, ticker, trade_date, cfg, stats
        )
    else:
        events_df = _clean_sse(orders_raw, trades_raw, ticker, trade_date, cfg, stats)

    stats.output_events = len(events_df)
    stats.output_snapshots = len(snap_df)
    return events_df, snap_df, stats


def _build_exchange_trade_key(trades_raw: pd.DataFrame, seq: np.ndarray) -> np.ndarray:
    """Build channel-scoped unique trade key so identical seq across channels never collide."""
    ch_col = next((c for c in _COL_ALIASES["channel"] if c in trades_raw.columns), None)
    if ch_col is not None:
        ch = trades_raw[ch_col].astype(str).str.strip().to_numpy()
        return np.array(
            [f"{c}:{int(s)}" for c, s in zip(ch, seq, strict=True)], dtype=object
        )
    return np.array([str(int(s)) for s in seq], dtype=object)


def clean_unique_trades_szse(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    *,
    trade_date: date,
    ticker: str,
) -> pd.DataFrame:
    """Extract deduplicated unique SZSE trades without double-counting dual book updates."""
    del orders_raw
    if trades_raw.empty:
        return pd.DataFrame(columns=TRADES_COLUMNS)
    cfg = MARKET_CONFIG[resolve_market_key(ticker)]
    ts = _to_int64(trades_raw[_pick_col(trades_raw, "time")]) * NS_PER_MS
    seq = _to_int64(trades_raw[_pick_col(trades_raw, "trade_seq")])
    code = trades_raw[_pick_col(trades_raw, "trade_code")].str.strip().str.upper()
    price = _to_int64(trades_raw[_pick_col(trades_raw, "trade_price")])
    vol = _to_int64(trades_raw[_pick_col(trades_raw, "trade_vol")])
    bid_oid = _to_int64(trades_raw[_pick_col(trades_raw, "bid_seq")])
    ask_oid = _to_int64(trades_raw[_pick_col(trades_raw, "ask_seq")])

    is_exec = (
        code.isin(cfg["trade_exec_codes"]).to_numpy() & (ts > 0) & (seq > 0) & (vol > 0)
    )
    if not np.any(is_exec):
        return pd.DataFrame(columns=TRADES_COLUMNS)

    keys = _build_exchange_trade_key(trades_raw, seq)[is_exec]
    ts_e = ts[is_exec]
    px_e = np.maximum(price[is_exec], 0)
    vol_e = vol[is_exec]
    bid_e = bid_oid[is_exec]
    ask_e = ask_oid[is_exec]

    is_cont = (ts_e >= 93_000_000 * NS_PER_MS) & (ts_e < 145_700_000 * NS_PER_MS)
    buy_agg = is_cont & (bid_e > 0) & (ask_e > 0) & (bid_e > ask_e)
    sell_agg = is_cont & (bid_e > 0) & (ask_e > 0) & (ask_e > bid_e)
    aggressor = np.where(
        buy_agg, SIDE_BUY, np.where(sell_agg, SIDE_SELL, SIDE_UNKNOWN)
    ).astype(np.int64)
    side_source = np.where(
        buy_agg | sell_agg,
        "seq_order",
        np.where(~is_cont, "auction_unknown", "unknown"),
    )

    df = pd.DataFrame(
        {
            "ticker": ticker,
            "trade_date": trade_date,
            "exchange_trade_key": keys,
            "timestamp": ts_e,
            "price": px_e,
            "volume": vol_e,
            "aggressor_side": aggressor,
            "side_source": side_source,
            "quality_flag": np.zeros(len(keys), dtype=np.int64),
        }
    )
    df = df.drop_duplicates(
        subset=["trade_date", "ticker", "exchange_trade_key"], keep="first"
    ).sort_values(["timestamp", "exchange_trade_key"], kind="mergesort")
    return df.reset_index(drop=True)[list(TRADES_COLUMNS)]


def clean_unique_trades_sse(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    *,
    trade_date: date,
    ticker: str,
) -> pd.DataFrame:
    """Extract deduplicated unique SSE trades preserving explicit BS flag or SIDE_UNKNOWN."""
    del orders_raw
    if trades_raw.empty:
        return pd.DataFrame(columns=TRADES_COLUMNS)
    ts = _to_int64(trades_raw[_pick_col(trades_raw, "time")]) * NS_PER_MS
    seq = _to_int64(trades_raw[_pick_col(trades_raw, "trade_seq")])
    price = _to_int64(trades_raw[_pick_col(trades_raw, "trade_price")])
    vol = _to_int64(trades_raw[_pick_col(trades_raw, "trade_vol")])
    bs_col = (
        _pick_col(trades_raw, "bs_flag") if "BS标志" in trades_raw.columns else None
    )
    bs_arr = (
        trades_raw[bs_col].astype(str).str.strip().str.upper().to_numpy()
        if bs_col is not None
        else np.full(len(trades_raw), "", dtype=object)
    )

    is_exec = (ts > 0) & (vol > 0)
    if not np.any(is_exec):
        return pd.DataFrame(columns=TRADES_COLUMNS)

    keys = _build_exchange_trade_key(trades_raw, seq)[is_exec]
    ts_e = ts[is_exec]
    px_e = np.maximum(price[is_exec], 0)
    vol_e = vol[is_exec]
    bs_e = bs_arr[is_exec]

    is_cont = (ts_e >= 93_000_000 * NS_PER_MS) & (ts_e < 145_700_000 * NS_PER_MS)
    buy_agg = is_cont & (bs_e == "B")
    sell_agg = is_cont & (bs_e == "S")
    aggressor = np.where(
        buy_agg, SIDE_BUY, np.where(sell_agg, SIDE_SELL, SIDE_UNKNOWN)
    ).astype(np.int64)
    side_source = np.where(
        buy_agg | sell_agg,
        "exchange_bs_flag",
        np.where(~is_cont, "auction_unknown", "unknown"),
    )

    df = pd.DataFrame(
        {
            "ticker": ticker,
            "trade_date": trade_date,
            "exchange_trade_key": keys,
            "timestamp": ts_e,
            "price": px_e,
            "volume": vol_e,
            "aggressor_side": aggressor,
            "side_source": side_source,
            "quality_flag": np.zeros(len(keys), dtype=np.int64),
        }
    )
    df = df.drop_duplicates(
        subset=["trade_date", "ticker", "exchange_trade_key"], keep="first"
    ).sort_values(["timestamp", "exchange_trade_key"], kind="mergesort")
    return df.reset_index(drop=True)[list(TRADES_COLUMNS)]


def clean_unique_trades(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    *,
    ticker: str,
    trade_date: date,
    market: str | None = None,
) -> pd.DataFrame:
    """Dispatch unique trade extraction by exchange market configuration."""
    market_key = market or resolve_market_key(ticker)
    if market_key not in MARKET_CONFIG:
        raise ValueError(f"Unknown market config key: {market_key!r}")
    if MARKET_CONFIG[market_key]["cancel_in_trade_stream"]:
        return clean_unique_trades_szse(
            orders_raw, trades_raw, trade_date=trade_date, ticker=ticker
        )
    return clean_unique_trades_sse(
        orders_raw, trades_raw, trade_date=trade_date, ticker=ticker
    )


def clean_ticker_frames_with_trades(
    orders_raw: pd.DataFrame,
    trades_raw: pd.DataFrame,
    snapshots_raw: pd.DataFrame,
    *,
    ticker: str,
    trade_date: date,
    market: str | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, CleaningStats]:
    """Clean ``(events_df, trades_df, snapshots_df, stats)`` separating book events and unique trades."""
    events_df, snap_df, stats = clean_ticker_frames(
        orders_raw,
        trades_raw,
        snapshots_raw,
        ticker=ticker,
        trade_date=trade_date,
        market=market,
    )
    trades_df = clean_unique_trades(
        orders_raw,
        trades_raw,
        ticker=ticker,
        trade_date=trade_date,
        market=market,
    )
    stats.output_trades = len(trades_df)
    return events_df, trades_df, snap_df, stats


def clean_ticker_directory_with_trades(
    ticker_dir: str | Path,
    *,
    ticker: str,
    trade_date: date,
    encoding: str = "gb18030",
    require_trades_file: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, CleaningStats]:
    """读取单只标的目录并清洗返回 ``(events_df, trades_df, snapshots_df, stats)``。"""
    base = Path(ticker_dir)
    orders_path = base / "逐笔委托.csv"
    trades_path = base / "逐笔成交.csv"
    snaps_path = base / "行情.csv"

    if require_trades_file and not trades_path.exists():
        raise FileNotFoundError(f"Missing raw trades CSV: {trades_path}")

    orders_raw = (
        _read_l2_csv(orders_path, encoding=encoding)
        if orders_path.exists()
        else pd.DataFrame()
    )
    trades_raw = (
        _read_l2_csv(trades_path, encoding=encoding)
        if trades_path.exists()
        else pd.DataFrame()
    )
    snaps_raw = (
        _read_l2_csv(snaps_path, encoding=encoding)
        if snaps_path.exists()
        else pd.DataFrame()
    )

    return clean_ticker_frames_with_trades(
        orders_raw,
        trades_raw,
        snaps_raw,
        ticker=ticker,
        trade_date=trade_date,
    )


def clean_ticker_directory(
    ticker_dir: str | Path,
    *,
    ticker: str,
    trade_date: date,
    encoding: str = "gb18030",
) -> tuple[pd.DataFrame, pd.DataFrame, CleaningStats]:
    """读取单只标的目录（含 ``逐笔委托.csv``/``逐笔成交.csv``/``行情.csv``）并清洗。"""
    base = Path(ticker_dir)
    orders_path = base / "逐笔委托.csv"
    trades_path = base / "逐笔成交.csv"
    snaps_path = base / "行情.csv"

    orders_raw = (
        _read_l2_csv(orders_path, encoding=encoding)
        if orders_path.exists()
        else pd.DataFrame()
    )
    trades_raw = (
        _read_l2_csv(trades_path, encoding=encoding)
        if trades_path.exists()
        else pd.DataFrame()
    )
    snaps_raw = (
        _read_l2_csv(snaps_path, encoding=encoding)
        if snaps_path.exists()
        else pd.DataFrame()
    )

    return clean_ticker_frames(
        orders_raw,
        trades_raw,
        snaps_raw,
        ticker=ticker,
        trade_date=trade_date,
    )
