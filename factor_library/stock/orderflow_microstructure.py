"""基于 Quant_cpp ``orderflow_engine`` 的 L2 微观结构日频因子（16 维）。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Sequence

import numpy as np
import pandas as pd

from data.orderflow_constants import (
    AFTERNOON_END_MS as _AFTERNOON_END_MS,
    AFTERNOON_START_MS as _AFTERNOON_START_MS,
    EVENT_ADD as _EVENT_ADD,
    EVENT_CANCEL as _EVENT_CANCEL,
    EVENT_EXECUTE as _EVENT_EXECUTE,
    MORNING_END_MS as _MORNING_END_MS,
    MORNING_START_MS as _MORNING_START_MS,
    NS_PER_MS as _MILLISECOND_NS,
    SIDE_BUY as _SIDE_BUY,
    SIDE_SELL as _SIDE_SELL,
)
from data.orderflow_export import events_arrays_to_py_array, import_orderflow_engine
from research.factor.interface import Factor

# 大单阈值：20 万元 = 200,000 元 * 10,000（定点价格单位为万分之一元）
_LARGE_ORDER_AMOUNT_FIXED = 2_000_000_000

MICROSTRUCTURE_FACTOR_NAMES: tuple[str, ...] = (
    "lob_obi_l1_mean",
    "lob_obi_l5_mean",
    "lob_obi_l10_mean",
    "lob_obi_tail_std",
    "lob_rel_spread_mean",
    "lob_depth_ratio_l1_l5",
    "lob_slope_diff_mean",
    "lob_vwap_mid_dev",
    "lob_microprice_dev",
    "lob_ofi_3s_sum",
    "l2_cancel_ratio",
    "l2_cancel_imbalance",
    "l2_vpin",
    "l2_active_buy_ratio",
    "l2_large_order_imbalance",
    "l2_kyle_lambda",
)


def _timestamp_ns_to_day_ms(ts_ns: np.ndarray) -> np.ndarray:
    """将 ``HHMMSSmmm * 1e6`` 纳秒整数转换为自午夜起的毫秒数。"""
    hhmmssmmm = ts_ns // _MILLISECOND_NS
    ms = hhmmssmmm % 1000
    hhmmss = hhmmssmmm // 1000
    sec = hhmmss % 100
    hhmm = hhmmss // 100
    minute = hhmm % 100
    hour = hhmm // 100
    return ((hour * 60 + minute) * 60 + sec) * 1000 + ms


def _continuous_mask(ts_ns: np.ndarray) -> np.ndarray:
    ms = ts_ns // _MILLISECOND_NS
    return ((ms >= _MORNING_START_MS) & (ms <= _MORNING_END_MS)) | (
        (ms >= _AFTERNOON_START_MS) & (ms < _AFTERNOON_END_MS)
    )


def _compute_lob_metrics(snaps: np.ndarray) -> dict[str, float]:
    """从 C++ ``BookSnapshot`` 结构化数组计算 10 个日频盘口因子。"""
    out: dict[str, float] = {
        k: np.nan for k in MICROSTRUCTURE_FACTOR_NAMES[:10]
    }
    if len(snaps) == 0:
        return out

    mid = snaps["mid_price"].astype(np.float64, copy=False)
    valid_mid = mid > 0.0
    if not np.any(valid_mid):
        return out

    s = snaps[valid_mid]
    mid_v = s["mid_price"].astype(np.float64, copy=False)
    best_bid = s["best_bid"].astype(np.float64, copy=False)
    best_ask = s["best_ask"].astype(np.float64, copy=False)
    spread = s["spread"].astype(np.float64, copy=False)
    bid_d1 = s["bid_depth_1"].astype(np.float64, copy=False)
    ask_d1 = s["ask_depth_1"].astype(np.float64, copy=False)
    bid_d5 = s["bid_depth_5"].astype(np.float64, copy=False)
    ask_d5 = s["ask_depth_5"].astype(np.float64, copy=False)
    imb1 = s["imbalance_1"].astype(np.float64, copy=False)
    imb5 = s["imbalance_5"].astype(np.float64, copy=False)
    imb10 = s["imbalance_10"].astype(np.float64, copy=False)
    bid_vwap5 = s["bid_vwap_5"].astype(np.float64, copy=False)
    ask_vwap5 = s["ask_vwap_5"].astype(np.float64, copy=False)
    slope_bid5 = s["slope_bid_5"].astype(np.float64, copy=False)
    slope_ask5 = s["slope_ask_5"].astype(np.float64, copy=False)

    out["lob_obi_l1_mean"] = float(np.nanmean(imb1))
    out["lob_obi_l5_mean"] = float(np.nanmean(imb5))
    out["lob_obi_l10_mean"] = float(np.nanmean(imb10))
    out["lob_obi_tail_std"] = float(np.nanstd(imb5)) if len(imb5) > 1 else 0.0
    out["lob_rel_spread_mean"] = float(np.nanmean(spread / mid_v))

    d1 = bid_d1 + ask_d1
    d5 = bid_d5 + ask_d5
    valid_d5 = d5 > 0.0
    if np.any(valid_d5):
        out["lob_depth_ratio_l1_l5"] = float(np.nanmean(d1[valid_d5] / d5[valid_d5]))

    out["lob_slope_diff_mean"] = float(np.nanmean(slope_bid5 - slope_ask5))

    valid_vwap = (bid_vwap5 > 0.0) & (ask_vwap5 > 0.0)
    if np.any(valid_vwap):
        vwap_mid = 0.5 * (bid_vwap5[valid_vwap] + ask_vwap5[valid_vwap])
        out["lob_vwap_mid_dev"] = float(
            np.nanmean((vwap_mid - mid_v[valid_vwap]) / mid_v[valid_vwap])
        )

    valid_d1 = d1 > 0.0
    if np.any(valid_d1):
        micro = (
            best_bid[valid_d1] * ask_d1[valid_d1]
            + best_ask[valid_d1] * bid_d1[valid_d1]
        ) / d1[valid_d1]
        out["lob_microprice_dev"] = float(
            np.nanmean((micro - mid_v[valid_d1]) / mid_v[valid_d1])
        )

    if len(s) >= 2:
        ofi = (
            (best_bid[1:] >= best_bid[:-1]).astype(np.float64) * bid_d1[1:]
            - (best_bid[1:] <= best_bid[:-1]).astype(np.float64) * bid_d1[:-1]
            - (best_ask[1:] <= best_ask[:-1]).astype(np.float64) * ask_d1[1:]
            + (best_ask[1:] >= best_ask[:-1]).astype(np.float64) * ask_d1[:-1]
        )
        mean_d1 = float(np.nanmean(d1))
        if mean_d1 > 0.0:
            out["lob_ofi_3s_sum"] = float(np.nansum(ofi) / mean_d1)

    return out


def _compute_vpin(
    exec_vol: np.ndarray,
    exec_side: np.ndarray,
    n_buckets: int = 50,
) -> float:
    """按等成交量桶计算 VPIN（Easley et al., 2012）。"""
    total_vol = float(np.sum(exec_vol))
    if total_vol <= 0.0 or len(exec_vol) < 2:
        return np.nan
    bucket_size = total_vol / float(n_buckets)
    if bucket_size <= 0.0:
        return np.nan

    cum_vol = np.cumsum(exec_vol, dtype=np.float64)
    bucket_ids = np.minimum((cum_vol / bucket_size).astype(np.int64), n_buckets - 1)
    buy_vol = np.where(exec_side == _SIDE_BUY, exec_vol, 0.0)
    sell_vol = np.where(exec_side == _SIDE_SELL, exec_vol, 0.0)

    b_buy = np.bincount(bucket_ids, weights=buy_vol, minlength=n_buckets)
    b_sell = np.bincount(bucket_ids, weights=sell_vol, minlength=n_buckets)
    b_tot = b_buy + b_sell
    non_empty = b_tot > 0.0
    if not np.any(non_empty):
        return np.nan
    return float(np.mean(np.abs(b_buy[non_empty] - b_sell[non_empty]) / b_tot[non_empty]))


def _compute_kyle_lambda(
    snaps: np.ndarray,
    exec_ts: np.ndarray,
    exec_amt_signed: np.ndarray,
) -> float:
    """1 分钟 mid_price 收益率对净主动成交额（亿元）的 OLS 斜率。"""
    if len(snaps) < 10 or len(exec_ts) < 10:
        return np.nan
    valid = snaps["mid_price"] > 0.0
    if np.sum(valid) < 10:
        return np.nan

    s = snaps[valid]
    snap_min = _timestamp_ns_to_day_ms(s["timestamp"]) // 60_000
    # 每个 1 分钟桶取最后一个有效 mid_price
    _, idx_rev = np.unique(snap_min[::-1], return_index=True)
    idx = (len(snap_min) - 1) - idx_rev
    idx.sort()
    mins = snap_min[idx]
    mids = s["mid_price"][idx].astype(np.float64)
    if len(mins) < 6:
        return np.nan

    ret_mins = mins[1:]
    rets = (mids[1:] - mids[:-1]) / mids[:-1]

    exec_min = _timestamp_ns_to_day_ms(exec_ts) // 60_000
    pos = np.searchsorted(ret_mins, exec_min)
    matched = (pos < len(ret_mins)) & (ret_mins[np.minimum(pos, len(ret_mins) - 1)] == exec_min)
    if not np.any(matched):
        return np.nan
    flow_per_min = np.bincount(
        pos[matched],
        weights=exec_amt_signed[matched] / 1e12,  # 定点单位(1e-4元) -> 亿元(1e8元)
        minlength=len(ret_mins),
    )

    finite = np.isfinite(rets) & np.isfinite(flow_per_min)
    if np.sum(finite) < 5:
        return np.nan
    x = flow_per_min[finite]
    y = rets[finite]
    x_c = x - np.mean(x)
    denom = float(np.dot(x_c, x_c))
    if denom <= 1e-18:
        return np.nan
    return float(np.dot(x_c, y - np.mean(y)) / denom)


def compute_ticker_day_microstructure(
    timestamp: np.ndarray,
    seq: np.ndarray,
    order_id: np.ndarray,
    price: np.ndarray,
    volume: np.ndarray,
    event_type: np.ndarray,
    side: np.ndarray,
    *,
    oe_module=None,
    snapshot_interval_ms: int = 3_000,
    tick_size: int = 100,
    vpin_buckets: int = 50,
    large_order_amount_fixed: int = _LARGE_ORDER_AMOUNT_FIXED,
) -> dict[str, float]:
    """对单只股票单日的事件数组运行 C++ LOB 重建并提取 16 维微观结构特征。"""
    oe = oe_module if oe_module is not None else import_orderflow_engine()
    arr = events_arrays_to_py_array(
        timestamp, seq, order_id, price, volume, event_type, side
    )
    snaps = oe.extract_features(
        arr,
        snapshot_interval_ms=snapshot_interval_ms,
        tick_size=tick_size,
        only_continuous=True,
        only_good=True,
    )
    metrics = _compute_lob_metrics(snaps)
    for k in MICROSTRUCTURE_FACTOR_NAMES[10:]:
        metrics[k] = np.nan

    cont = _continuous_mask(arr["timestamp"])
    if not np.any(cont):
        return metrics

    ts_c = arr["timestamp"][cont]
    ev_c = arr["type"][cont]
    sd_c = arr["side"][cont]
    px_c = arr["price"][cont].astype(np.float64)
    vol_c = arr["volume"][cont].astype(np.float64)

    n_add = int(np.sum(ev_c == _EVENT_ADD))
    cancel_mask = ev_c == _EVENT_CANCEL
    n_cancel = int(np.sum(cancel_mask))
    if n_add > 0:
        metrics["l2_cancel_ratio"] = float(n_cancel / n_add)

    if n_cancel > 0:
        c_vol = vol_c[cancel_mask]
        c_side = sd_c[cancel_mask]
        c_buy = float(np.sum(c_vol[c_side == _SIDE_BUY]))
        c_sell = float(np.sum(c_vol[c_side == _SIDE_SELL]))
        c_tot = c_buy + c_sell
        if c_tot > 0.0:
            metrics["l2_cancel_imbalance"] = float((c_buy - c_sell) / c_tot)

    exec_mask = ev_c == _EVENT_EXECUTE
    if np.any(exec_mask):
        e_ts = ts_c[exec_mask]
        e_sd = sd_c[exec_mask]
        e_vol = vol_c[exec_mask]
        e_amt = px_c[exec_mask] * e_vol

        metrics["l2_vpin"] = _compute_vpin(e_vol, e_sd, n_buckets=vpin_buckets)

        buy_m = e_sd == _SIDE_BUY
        sell_m = e_sd == _SIDE_SELL
        b_vol = float(np.sum(e_vol[buy_m]))
        s_vol = float(np.sum(e_vol[sell_m]))
        if b_vol + s_vol > 0.0:
            metrics["l2_active_buy_ratio"] = float(b_vol / (b_vol + s_vol))

        tot_amt = float(np.sum(e_amt))
        if tot_amt > 0.0:
            large_m = e_amt >= float(large_order_amount_fixed)
            l_buy = float(np.sum(e_amt[large_m & buy_m]))
            l_sell = float(np.sum(e_amt[large_m & sell_m]))
            metrics["l2_large_order_imbalance"] = float((l_buy - l_sell) / tot_amt)

        signed_amt = np.where(buy_m, e_amt, np.where(sell_m, -e_amt, 0.0))
        metrics["l2_kyle_lambda"] = _compute_kyle_lambda(snaps, e_ts, signed_amt)

    return metrics


def compute_daily_microstructure_from_events(
    events: pd.DataFrame,
    *,
    max_workers: int = 1,
    snapshot_interval_ms: int = 3_000,
    tick_size: int = 100,
) -> pd.DataFrame:
    """对多标的/多日期的 ``cn_stock_orderflow_events`` 计算 16 维日频微观结构因子表。"""
    cols = ["date", "ticker", *MICROSTRUCTURE_FACTOR_NAMES]
    if events.empty:
        return pd.DataFrame(columns=cols)

    work = events.copy()
    if "trade_date" in work.columns and "date" not in work.columns:
        work = work.rename(columns={"trade_date": "date"})
    work = work.sort_values(["date", "ticker", "seq"], kind="mergesort")
    oe = import_orderflow_engine()

    # 提取底层 NumPy 数组后按 (date, ticker) 切片，避免 pandas groupby 开销
    dates_arr = pd.to_datetime(work["date"]).to_numpy()
    tickers_arr = work["ticker"].to_numpy()
    ts_arr = work["timestamp"].to_numpy(dtype=np.uint64, copy=False)
    seq_arr = work["seq"].to_numpy(dtype=np.uint64, copy=False)
    oid_arr = work["order_id"].to_numpy(dtype=np.uint64, copy=False)
    px_arr = work["price"].to_numpy(dtype=np.int64, copy=False)
    vol_arr = work["volume"].to_numpy(dtype=np.int64, copy=False)
    ev_arr = work["event_type"].to_numpy(dtype=np.uint8, copy=False)
    sd_arr = work["side"].to_numpy(dtype=np.int8, copy=False)

    boundaries = np.flatnonzero(
        (dates_arr[1:] != dates_arr[:-1]) | (tickers_arr[1:] != tickers_arr[:-1])
    ) + 1
    starts = np.concatenate(([0], boundaries))
    ends = np.concatenate((boundaries, [len(work)]))

    def _run_slice(idx_pair: tuple[int, int]) -> dict[str, object]:
        s, e = idx_pair
        res = compute_ticker_day_microstructure(
            ts_arr[s:e],
            seq_arr[s:e],
            oid_arr[s:e],
            px_arr[s:e],
            vol_arr[s:e],
            ev_arr[s:e],
            sd_arr[s:e],
            oe_module=oe,
            snapshot_interval_ms=snapshot_interval_ms,
            tick_size=tick_size,
        )
        res["date"] = pd.Timestamp(dates_arr[s])
        res["ticker"] = str(tickers_arr[s])
        return res

    slices = list(zip(starts.tolist(), ends.tolist()))
    if max_workers > 1 and len(slices) > 1:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            rows = list(pool.map(_run_slice, slices))
    else:
        rows = [_run_slice(p) for p in slices]

    out = pd.DataFrame(rows, columns=cols)
    return out.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)


def _make_factor_cls(factor_name: str, desc: str) -> type[Factor]:
    cls_name = "".join(part.capitalize() for part in factor_name.split("_"))

    def _depends_on(self: Factor) -> list[str]:
        return ["cn_stock_orderflow_events"]

    def _compute(self: Factor, data: dict[str, pd.DataFrame]) -> pd.DataFrame:
        panel = compute_daily_microstructure_from_events(
            data["cn_stock_orderflow_events"]
        )
        return panel[["date", "ticker", self.name]].copy()

    return type(
        cls_name,
        (Factor,),
        {
            "name": factor_name,
            "description": desc,
            "category": "time_series",
            "frequency": "daily",
            "asset_types": ("equity",),
            "version": "1.0",
            "depends_on": _depends_on,
            "compute": _compute,
            "__module__": __name__,
        },
    )


_FACTOR_DESCS: Sequence[tuple[str, str]] = (
    ("lob_obi_l1_mean", "Daily mean L1 order book imbalance from C++ 3s LOB"),
    ("lob_obi_l5_mean", "Daily mean L5 order book imbalance from C++ 3s LOB"),
    ("lob_obi_l10_mean", "Daily mean L10 order book imbalance from C++ 3s LOB"),
    ("lob_obi_tail_std", "Daily std of L5 order book imbalance from C++ 3s LOB"),
    ("lob_rel_spread_mean", "Daily mean relative bid-ask spread from C++ 3s LOB"),
    ("lob_depth_ratio_l1_l5", "Daily mean L1/L5 depth concentration from C++ 3s LOB"),
    ("lob_slope_diff_mean", "Daily mean bid-ask depth slope asymmetry from C++ 3s LOB"),
    ("lob_vwap_mid_dev", "Daily mean top-5 VWAP midpoint deviation from C++ 3s LOB"),
    ("lob_microprice_dev", "Daily mean microprice deviation from mid_price"),
    ("lob_ofi_3s_sum", "Normalized daily Cont OFI on C++ 3s reconstructed LOB"),
    ("l2_cancel_ratio", "Continuous-session cancel-to-add order ratio"),
    ("l2_cancel_imbalance", "Continuous-session directional cancel volume imbalance"),
    ("l2_vpin", "50-bucket volume-synchronized probability of informed trading"),
    ("l2_active_buy_ratio", "Share of buyer-initiated continuous execution volume"),
    ("l2_large_order_imbalance", "Net large-order (>=200k CNY) execution imbalance"),
    ("l2_kyle_lambda", "1-min mid-return vs signed execution flow OLS impact"),
)

for _fname, _fdesc in _FACTOR_DESCS:
    globals()["".join(p.capitalize() for p in _fname.split("_"))] = _make_factor_cls(
        _fname, _fdesc
    )

__all__ = [
    "MICROSTRUCTURE_FACTOR_NAMES",
    "compute_daily_microstructure_from_events",
    "compute_ticker_day_microstructure",
    *["".join(p.capitalize() for p in n.split("_")) for n, _ in _FACTOR_DESCS],
]
