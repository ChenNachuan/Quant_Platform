#!/usr/bin/env python3
"""使用 Quant_cpp ``orderflow_engine`` 流式构建 16 维 L2 微观结构日频因子。"""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import hashlib
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.config import get_data_root  # noqa: E402
from data.orderflow_export import import_orderflow_engine  # noqa: E402
from factor_library.stock import orderflow_microstructure as _om  # noqa: E402
from factor_library.stock.orderflow_microstructure import (  # noqa: E402
    MICROSTRUCTURE_FACTOR_NAMES,
    MICROSTRUCTURE_FACTOR_VERSION,
    compute_ticker_day_microstructure,
)
from research.factor.storage import (  # noqa: E402
    save_factor_full,
    save_factor_replace_range,
)

_FACTORS_BY_NAME = {
    cls().name: cls()
    for cls in (
        getattr(_om, "".join(p.capitalize() for p in n.split("_")))
        for n in MICROSTRUCTURE_FACTOR_NAMES
    )
}

L2_CACHE_CONTRACT_VERSION = "2"

_EVENT_COLS = [
    "trade_date",
    "ticker",
    "timestamp",
    "seq",
    "order_id",
    "price",
    "volume",
    "event_type",
    "side",
]


def _list_event_files(data_root: Path, start: str, end: str) -> list[Path]:
    events_dir = data_root / "asset" / "cn_stock_orderflow_events"
    if not events_dir.exists():
        return []
    out: list[Path] = []
    for p in sorted(events_dir.glob("*.parquet")):
        if p.name.startswith("._"):
            continue
        stem = p.stem
        if len(stem) == 10 and start <= stem <= end:
            out.append(p)
    return out


def _resolve_trades_path(events_path: Path, trades_path: Path | None) -> Path:
    if trades_path is not None:
        return trades_path
    return events_path.parents[1] / "cn_stock_orderflow_trades" / events_path.name


def _file_fingerprint(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _validate_trade_date_series(
    raw_dates: pd.Series,
    *,
    expected_date: pd.Timestamp,
    table_name: str,
    path: Path,
) -> pd.Series:
    if raw_dates.isna().any():
        raise ValueError(f"{table_name} contains null trade_date values: {path}")
    parsed = pd.to_datetime(raw_dates, errors="coerce")
    if parsed.isna().any():
        raise ValueError(f"{table_name} contains unparseable trade_date values: {path}")
    normalized = parsed.dt.normalize()
    bad = normalized != expected_date
    if bad.any():
        found = sorted({d.strftime("%Y-%m-%d") for d in normalized[bad]})
        raise ValueError(
            f"{table_name} trade_date mismatch in {path}: "
            f"expected {expected_date.strftime('%Y-%m-%d')}, got {found}"
        )
    return normalized


def _validate_non_empty_strings(
    series: pd.Series,
    *,
    col_name: str,
    table_name: str,
    path: Path,
) -> None:
    if series.isna().any():
        raise ValueError(f"{table_name} contains null {col_name} values: {path}")
    if (series.astype(str).str.strip() == "").any():
        raise ValueError(f"{table_name} contains empty {col_name} values: {path}")


def _validate_trades_table(
    trades_df: pd.DataFrame,
    *,
    trade_date: pd.Timestamp,
    target_date_str: str,
    resolved_trades: Path,
) -> None:
    _validate_trade_date_series(
        trades_df["trade_date"],
        expected_date=trade_date,
        table_name="trades",
        path=resolved_trades,
    )
    _validate_non_empty_strings(
        trades_df["ticker"],
        col_name="ticker",
        table_name="trades",
        path=resolved_trades,
    )
    _validate_non_empty_strings(
        trades_df["exchange_trade_key"],
        col_name="exchange_trade_key",
        table_name="trades",
        path=resolved_trades,
    )
    dup_mask = trades_df.duplicated(
        subset=["trade_date", "ticker", "exchange_trade_key"], keep=False
    )
    if dup_mask.any():
        raise ValueError(
            f"Duplicate exchange_trade_key in trades for {target_date_str}: {resolved_trades}"
        )


def process_single_day(
    parquet_path: Path,
    *,
    trades_path: Path | None = None,
    snapshot_interval_ms: int = 3_000,
    tick_size: int = 100,
) -> pd.DataFrame:
    """按 Row Group 流式读取单日 L2 事件表与唯一成交表并用 C++ ``orderflow_engine`` 提取 v2 16 维日频因子。"""
    resolved_trades = _resolve_trades_path(parquet_path, trades_path)
    if not resolved_trades.exists():
        raise FileNotFoundError(
            f"Unique trades parquet not found for cn_stock_orderflow_trades: {resolved_trades}"
        )

    trade_date = pd.Timestamp(parquet_path.stem).normalize()
    target_date_str = trade_date.strftime("%Y-%m-%d")

    trades_df = pd.read_parquet(resolved_trades)
    for req_col in ("trade_date", "ticker", "exchange_trade_key"):
        if req_col not in trades_df.columns:
            raise ValueError(
                f"trades table missing required {req_col} column: {resolved_trades}"
            )

    trades_by_key: dict[tuple[str, str], pd.DataFrame] = {}
    empty_trades = pd.DataFrame(columns=trades_df.columns)
    if not trades_df.empty:
        _validate_trades_table(
            trades_df,
            trade_date=trade_date,
            target_date_str=target_date_str,
            resolved_trades=resolved_trades,
        )
        for tk, grp in trades_df.groupby("ticker", sort=False):
            trades_by_key[(target_date_str, str(tk))] = grp

    oe = import_orderflow_engine()
    pf = pq.ParquetFile(parquet_path)
    if "trade_date" not in pf.schema_arrow.names:
        raise ValueError(
            f"events table missing required trade_date column: {parquet_path}"
        )
    rows, total_event_rows = _compute_events_rows(
        pf,
        parquet_path,
        trade_date=trade_date,
        target_date_str=target_date_str,
        trades_by_key=trades_by_key,
        empty_trades=empty_trades,
        oe=oe,
        snapshot_interval_ms=snapshot_interval_ms,
        tick_size=tick_size,
    )
    if total_event_rows == 0:
        if not trades_df.empty:
            raise ValueError(
                f"Invalid empty events table with non-empty trades for {target_date_str}: {parquet_path}"
            )
        return pd.DataFrame(columns=["date", "ticker", *MICROSTRUCTURE_FACTOR_NAMES])
    if not rows:
        raise ValueError(
            f"Non-empty events produced empty microstructure output for {target_date_str}: {parquet_path}"
        )
    out = pd.DataFrame(rows, columns=["date", "ticker", *MICROSTRUCTURE_FACTOR_NAMES])
    return out.drop_duplicates(subset=["date", "ticker"], keep="last").reset_index(
        drop=True
    )


def _compute_events_rows(
    pf: pq.ParquetFile,
    parquet_path: Path,
    *,
    trade_date: pd.Timestamp,
    target_date_str: str,
    trades_by_key: dict[tuple[str, str], pd.DataFrame],
    empty_trades: pd.DataFrame,
    oe: object,
    snapshot_interval_ms: int,
    tick_size: int,
) -> tuple[list[dict[str, object]], int]:
    rows: list[dict[str, object]] = []
    total_event_rows = 0

    for rg_idx in range(pf.num_row_groups):
        table = pf.read_row_group(rg_idx, columns=_EVENT_COLS)
        if table.num_rows == 0:
            continue
        total_event_rows += table.num_rows
        _validate_trade_date_series(
            table.column("trade_date").to_pandas(),
            expected_date=trade_date,
            table_name="events",
            path=parquet_path,
        )
        _validate_non_empty_strings(
            table.column("ticker").to_pandas(),
            col_name="ticker",
            table_name="events",
            path=parquet_path,
        )

        tickers_arr = table.column("ticker").to_numpy(zero_copy_only=False)
        ts_arr = (
            table.column("timestamp")
            .to_numpy(zero_copy_only=False)
            .astype(np.uint64, copy=False)
        )
        seq_arr = (
            table.column("seq")
            .to_numpy(zero_copy_only=False)
            .astype(np.uint64, copy=False)
        )
        oid_arr = (
            table.column("order_id")
            .to_numpy(zero_copy_only=False)
            .astype(np.uint64, copy=False)
        )
        px_arr = (
            table.column("price")
            .to_numpy(zero_copy_only=False)
            .astype(np.int64, copy=False)
        )
        vol_arr = (
            table.column("volume")
            .to_numpy(zero_copy_only=False)
            .astype(np.int64, copy=False)
        )
        ev_arr = (
            table.column("event_type")
            .to_numpy(zero_copy_only=False)
            .astype(np.uint8, copy=False)
        )
        sd_arr = (
            table.column("side")
            .to_numpy(zero_copy_only=False)
            .astype(np.int8, copy=False)
        )

        # 快速路径：build_orderflow_l2.py 落盘时每个 Row Group 为单标的且已按 seq 排好序
        if tickers_arr[0] == tickers_arr[-1]:
            if len(seq_arr) > 1 and np.any(seq_arr[1:] < seq_arr[:-1]):
                order = np.argsort(seq_arr, kind="mergesort")
                ts_arr, seq_arr, oid_arr = ts_arr[order], seq_arr[order], oid_arr[order]
                px_arr, vol_arr, ev_arr, sd_arr = (
                    px_arr[order],
                    vol_arr[order],
                    ev_arr[order],
                    sd_arr[order],
                )
            tk_str = str(tickers_arr[0])
            res = compute_ticker_day_microstructure(
                ts_arr,
                seq_arr,
                oid_arr,
                px_arr,
                vol_arr,
                ev_arr,
                sd_arr,
                trades=trades_by_key.get((target_date_str, tk_str), empty_trades),
                oe_module=oe,
                snapshot_interval_ms=snapshot_interval_ms,
                tick_size=tick_size,
            )
            res["date"] = trade_date
            res["ticker"] = tk_str
            rows.append(res)
            continue

        # 兜底路径：若 Row Group 内含多只标的则按标的分片
        boundaries = np.flatnonzero(tickers_arr[1:] != tickers_arr[:-1]) + 1
        starts = np.concatenate(([0], boundaries))
        ends = np.concatenate((boundaries, [len(tickers_arr)]))
        for s, e in zip(starts.tolist(), ends.tolist()):
            tk_str = str(tickers_arr[s])
            t_slice = trades_by_key.get((target_date_str, tk_str), empty_trades)
            sub_seq = seq_arr[s:e]
            if len(sub_seq) > 1 and np.any(sub_seq[1:] < sub_seq[:-1]):
                order = np.argsort(sub_seq, kind="mergesort")
                res = compute_ticker_day_microstructure(
                    ts_arr[s:e][order],
                    sub_seq[order],
                    oid_arr[s:e][order],
                    px_arr[s:e][order],
                    vol_arr[s:e][order],
                    ev_arr[s:e][order],
                    sd_arr[s:e][order],
                    trades=t_slice,
                    oe_module=oe,
                    snapshot_interval_ms=snapshot_interval_ms,
                    tick_size=tick_size,
                )
            else:
                res = compute_ticker_day_microstructure(
                    ts_arr[s:e],
                    sub_seq,
                    oid_arr[s:e],
                    px_arr[s:e],
                    vol_arr[s:e],
                    ev_arr[s:e],
                    sd_arr[s:e],
                    trades=t_slice,
                    oe_module=oe,
                    snapshot_interval_ms=snapshot_interval_ms,
                    tick_size=tick_size,
                )
            res["date"] = trade_date
            res["ticker"] = tk_str
            rows.append(res)

    return rows, total_event_rows


def _process_and_cache_day(
    args_tuple: tuple[str, str, str, int, int],
) -> tuple[str, int, float]:
    path_str, trades_str, cache_str, snapshot_interval_ms, tick_size = args_tuple
    ev_path = Path(path_str)
    tr_path = Path(trades_str)
    cache_path = Path(cache_str)
    meta_path = cache_path.with_suffix(".meta.json")
    t0 = time.perf_counter()
    day_df = process_single_day(
        ev_path,
        trades_path=tr_path,
        snapshot_interval_ms=snapshot_interval_ms,
        tick_size=tick_size,
    )
    tmp_path = cache_path.with_suffix(".parquet.tmp")
    day_df.to_parquet(tmp_path, index=False)
    tmp_path.replace(cache_path)
    meta_payload = {
        "version": MICROSTRUCTURE_FACTOR_VERSION,
        "cache_contract_version": L2_CACHE_CONTRACT_VERSION,
        "date": ev_path.stem,
        "snapshot_interval_ms": snapshot_interval_ms,
        "tick_size": tick_size,
        "events_fp": _file_fingerprint(ev_path),
        "trades_fp": _file_fingerprint(tr_path),
        "n_rows": len(day_df),
    }
    meta_path.write_text(json.dumps(meta_payload, sort_keys=True), encoding="utf-8")
    return ev_path.stem, len(day_df), time.perf_counter() - t0


def _cache_is_valid(
    cache_file: Path,
    ev_path: Path,
    tr_path: Path,
    *,
    snapshot_interval_ms: int = 3_000,
    tick_size: int = 100,
) -> bool:
    meta_file = cache_file.with_suffix(".meta.json")
    if not cache_file.exists() or not meta_file.exists() or not tr_path.exists():
        return False
    try:
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        cache_rows = pq.ParquetFile(cache_file).metadata.num_rows
        ev_rows = pq.ParquetFile(ev_path).metadata.num_rows
        tr_rows = pq.ParquetFile(tr_path).metadata.num_rows
    except (OSError, ValueError):
        return False
    if meta.get("cache_contract_version") != L2_CACHE_CONTRACT_VERSION:
        return False
    if cache_rows != meta.get("n_rows"):
        return False
    if cache_rows == 0 and (ev_rows > 0 or tr_rows > 0):
        return False
    return (
        meta.get("version") == MICROSTRUCTURE_FACTOR_VERSION
        and meta.get("date") == ev_path.stem
        and meta.get("snapshot_interval_ms") == snapshot_interval_ms
        and meta.get("tick_size") == tick_size
        and meta.get("events_fp") == _file_fingerprint(ev_path)
        and meta.get("trades_fp") == _file_fingerprint(tr_path)
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build 16 L2 microstructure factors via Quant_cpp."
    )
    parser.add_argument("--start", default="2025-01-01")
    parser.add_argument("--end", default="2025-06-30")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--snapshot-interval-ms", type=int, default=3_000)
    parser.add_argument("--tick-size", type=int, default=100)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument(
        "--full-overwrite",
        action="store_true",
        help="Explicitly overwrite the entire factor version directory instead of replace_range.",
    )
    args = parser.parse_args()

    data_root = get_data_root()
    files = _list_event_files(data_root, args.start, args.end)
    if args.limit > 0:
        files = files[: args.limit]
    if not files:
        print("No event parquet files found.")
        return

    cache_dir = (
        data_root
        / "factors"
        / "daily"
        / f"_l2_micro_cache_v{MICROSTRUCTURE_FACTOR_VERSION}"
    )
    cache_dir.mkdir(parents=True, exist_ok=True)

    pending: list[tuple[str, str, str, int, int]] = []
    selected_cache_files: list[Path] = []
    for path in files:
        tr_path = _resolve_trades_path(path, None)
        cache_file = cache_dir / f"{path.stem}.parquet"
        selected_cache_files.append(cache_file)
        if args.resume and _cache_is_valid(
            cache_file,
            path,
            tr_path,
            snapshot_interval_ms=args.snapshot_interval_ms,
            tick_size=args.tick_size,
        ):
            continue
        pending.append(
            (
                str(path),
                str(tr_path),
                str(cache_file),
                args.snapshot_interval_ms,
                args.tick_size,
            )
        )

    t_all = time.perf_counter()
    print(
        f"Total files: {len(files)}, cached: {len(files) - len(pending)}, pending: {len(pending)}, workers: {args.workers}",
        flush=True,
    )

    if pending:
        if args.workers <= 1:
            for idx, item in enumerate(pending, 1):
                stem, n_tickers, elapsed = _process_and_cache_day(item)
                print(
                    f"[{idx}/{len(pending)}] {stem}: {n_tickers} tickers in {elapsed:.1f}s",
                    flush=True,
                )
        else:
            with ProcessPoolExecutor(max_workers=args.workers) as pool:
                futures = [
                    pool.submit(_process_and_cache_day, item) for item in pending
                ]
                for idx, fut in enumerate(as_completed(futures), 1):
                    stem, n_tickers, elapsed = fut.result()
                    print(
                        f"[{idx}/{len(pending)}] {stem}: {n_tickers} tickers in {elapsed:.1f}s",
                        flush=True,
                    )

    if not selected_cache_files:
        print("No event files found for the requested range.", flush=True)
        return

    non_empty_frames: list[pd.DataFrame] = []
    for path, cache_file in zip(files, selected_cache_files):
        day_df = pd.read_parquet(cache_file)
        if day_df.empty:
            print(
                f"Skipping empty day {path.stem} (no events/trades); existing history preserved.",
                flush=True,
            )
            continue
        day_df["date"] = pd.to_datetime(day_df["date"]).dt.normalize()
        expected_dt = pd.Timestamp(path.stem).normalize()
        if not (day_df["date"] == expected_dt).all():
            raise ValueError(
                f"Cached factor frame date mismatch for {path.stem}: {cache_file}"
            )
        non_empty_frames.append(day_df)

    if not non_empty_frames:
        print(
            "No non-empty factor rows produced; existing history left unchanged.",
            flush=True,
        )
        return

    full = pd.concat(non_empty_frames, ignore_index=True)
    full["date"] = pd.to_datetime(full["date"]).dt.normalize()
    full = full.sort_values(["date", "ticker"], kind="mergesort").reset_index(drop=True)
    processed_dates = sorted(pd.to_datetime(full["date"]).dt.normalize().unique())

    for name in MICROSTRUCTURE_FACTOR_NAMES:
        factor_df = full[["date", "ticker", name]].copy()
        if args.full_overwrite:
            save_factor_full(_FACTORS_BY_NAME[name], factor_df)
        else:
            save_factor_replace_range(
                _FACTORS_BY_NAME[name],
                factor_df,
                dates=processed_dates,
            )
        print(f"Saved {name}: {len(factor_df):,} rows", flush=True)

    print(
        f"All 16 L2 microstructure factors saved in {time.perf_counter() - t_all:.1f}s"
    )


if __name__ == "__main__":
    main()
