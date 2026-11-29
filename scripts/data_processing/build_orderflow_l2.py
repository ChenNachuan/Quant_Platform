#!/usr/bin/env python3
"""将 QDC ``cn_tick_l2`` 原始 7z/CSV 清洗为标准 Parquet 规范表落盘至 ``$QUANT_DATA_ROOT/asset/``。

输出路径（严格遵循 ``data/storage_schema.py``）：
- ``$QUANT_DATA_ROOT/asset/cn_stock_orderflow_events/{YYYY-MM-DD}.parquet``
- ``$QUANT_DATA_ROOT/asset/cn_stock_orderflow_snapshots/{YYYY-MM-DD}.parquet``

每只标的写入独立 Row Group（ZSTD 压缩），便于按 ``ticker`` 谓词下推高效读取。
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import pandas as pd  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from core.asset_rules import validate_etf_ticker, validate_stock_ticker  # noqa: E402
from data.orderflow_cleaner import CleaningStats, clean_ticker_directory  # noqa: E402
from data.storage_schema import PARTITION_PATHS, SCHEMA  # noqa: E402


def _asset_domain(ticker: str) -> str:
    """按平台资产域严格隔离：股票 -> stock，ETF -> etf。"""
    if validate_etf_ticker(ticker):
        return "etf"
    if validate_stock_ticker(ticker):
        return "stock"
    raise ValueError(f"Ticker {ticker!r} is neither a valid CN stock nor ETF")


DEFAULT_DATA_ROOT = Path(
    os.environ.get("QUANT_DATA_ROOT", "/Users/nachuan/Documents/Quant_Data")
)
DEFAULT_TICKERS: tuple[str, ...] = (
    "000001.SZ",
    "000858.SZ",
    "300750.SZ",
    "159915.SZ",
    "600000.SH",
    "600519.SH",
)
DEFAULT_DATES: tuple[str, ...] = ("20250102", "20250103", "20250106")


def _parse_date(token: str) -> date:
    s = token.strip().replace("-", "")
    if len(s) != 8 or not s.isdigit():
        raise ValueError(f"Invalid date {token!r}; expected YYYYMMDD or YYYY-MM-DD")
    return datetime.strptime(s, "%Y%m%d").date()


def _find_archive(raw_root: Path, trade_date: date) -> Path:
    ymd = trade_date.strftime("%Y%m%d")
    ym = trade_date.strftime("%Y%m")
    y = trade_date.strftime("%Y")
    candidates = [
        raw_root / y / ym / f"{ymd}.7z",
        raw_root / ym / f"{ymd}.7z",
        raw_root / f"{ymd}.7z",
    ]
    for cand in candidates:
        if cand.exists():
            return cand
    raise FileNotFoundError(
        f"7z archive for {trade_date} not found under {raw_root}; tried {candidates}"
    )


def _extract_tickers_from_7z(
    archive: Path,
    tickers: list[str],
    dest_dir: Path,
) -> list[str]:
    """一次扫描从 7z 解压全部目标标的目录；若个别标的不在包内，继续处理已提取的标的。"""
    dest_dir.mkdir(parents=True, exist_ok=True)
    cmd = ["bsdtar", "-xf", str(archive), "-C", str(dest_dir), *tickers]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    found = [t for t in tickers if (dest_dir / t).is_dir()]
    if proc.returncode != 0 and not found:
        raise RuntimeError(
            f"bsdtar failed for {archive} (rc={proc.returncode}): {proc.stderr.strip()}"
        )
    missing = sorted(set(tickers) - set(found))
    if missing:
        print(f"  [WARN] {archive.name} 缺少标的: {missing}", flush=True)
    return found


def _write_grouped_parquet_atomic(
    frames_by_ticker: list[tuple[str, pd.DataFrame]],
    out_path: Path,
    *,
    table_name: str,
    compression: str = "zstd",
) -> int:
    """校验每只标的 DataFrame 并按标的分 Row Group 原子落盘。"""
    schema_validator = SCHEMA[table_name]
    validated_tables: list[pa.Table] = []
    total_rows = 0

    for ticker, df in frames_by_ticker:
        if df.empty:
            continue
        checked = schema_validator.validate(df)
        arrow_tbl = pa.Table.from_pandas(checked, preserve_index=False)
        # 确保 trade_date 为 date32，避免 pandas object 落盘歧义
        if "trade_date" in arrow_tbl.schema.names:
            idx = arrow_tbl.schema.get_field_index("trade_date")
            arrow_tbl = arrow_tbl.set_column(
                idx,
                "trade_date",
                pa.array(checked["trade_date"].tolist(), type=pa.date32()),
            )
        validated_tables.append(arrow_tbl)
        total_rows += len(checked)

    if not validated_tables:
        return 0

    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
    arrow_schema = validated_tables[0].schema
    writer = pq.ParquetWriter(tmp_path, arrow_schema, compression=compression)
    try:
        for tbl in validated_tables:
            writer.write_table(tbl.cast(arrow_schema))
    except Exception:
        writer.close()
        if tmp_path.exists():
            tmp_path.unlink()
        raise
    else:
        writer.close()

    os.replace(tmp_path, out_path)
    return total_rows


def process_day(
    trade_date: date,
    tickers: list[str],
    *,
    raw_root: Path,
    data_root: Path,
    extracted_dir: Path | None = None,
    overwrite: bool = False,
    compression: str = "zstd",
) -> list[CleaningStats]:
    """处理单个交易日，按资产类别（stock / etf）分别落盘事件表与十档快照表。"""
    iso_date = trade_date.isoformat()
    domains_needed = sorted({_asset_domain(t) for t in tickers})
    target_paths: dict[str, tuple[Path, Path]] = {}
    for dom in domains_needed:
        ev_tbl = f"cn_{dom}_orderflow_events"
        sn_tbl = f"cn_{dom}_orderflow_snapshots"
        target_paths[dom] = (
            data_root / PARTITION_PATHS[ev_tbl].format(date=iso_date),
            data_root / PARTITION_PATHS[sn_tbl].format(date=iso_date),
        )

    if not overwrite and all(
        ev_p.exists() and sn_p.exists() for ev_p, sn_p in target_paths.values()
    ):
        print(f"[{iso_date}] 已存在，跳过（使用 --overwrite 覆盖）", flush=True)
        return []

    t0 = time.perf_counter()
    stats_list: list[CleaningStats] = []

    def _run_on_dir(day_dir: Path, available_tickers: list[str]) -> None:
        event_frames: dict[str, list[tuple[str, pd.DataFrame]]] = {
            d: [] for d in domains_needed
        }
        snap_frames: dict[str, list[tuple[str, pd.DataFrame]]] = {
            d: [] for d in domains_needed
        }
        for ticker in sorted(available_tickers):
            t_dir = day_dir / ticker
            if not t_dir.is_dir():
                continue
            dom = _asset_domain(ticker)
            ev_df, sn_df, st = clean_ticker_directory(
                t_dir, ticker=ticker, trade_date=trade_date
            )
            event_frames[dom].append((ticker, ev_df))
            snap_frames[dom].append((ticker, sn_df))
            stats_list.append(st)

        elapsed = time.perf_counter() - t0
        for dom in domains_needed:
            ev_path, sn_path = target_paths[dom]
            n_ev = _write_grouped_parquet_atomic(
                event_frames[dom],
                ev_path,
                table_name=f"cn_{dom}_orderflow_events",
                compression=compression,
            )
            n_sn = _write_grouped_parquet_atomic(
                snap_frames[dom],
                sn_path,
                table_name=f"cn_{dom}_orderflow_snapshots",
                compression=compression,
            )
            ev_mb = ev_path.stat().st_size / (1024 * 1024) if ev_path.exists() else 0
            sn_mb = sn_path.stat().st_size / (1024 * 1024) if sn_path.exists() else 0
            print(
                f"[{iso_date}][{dom}] 完成 ({elapsed:.1f}s): "
                f"events={n_ev:,} ({ev_mb:.2f} MB) -> {ev_path.relative_to(data_root)}, "
                f"snapshots={n_sn:,} ({sn_mb:.2f} MB) -> {sn_path.relative_to(data_root)}",
                flush=True,
            )

    if extracted_dir is not None and extracted_dir.is_dir():
        available = [t for t in tickers if (extracted_dir / t).is_dir()]
        missing = sorted(set(tickers) - set(available))
        if missing:
            # 补解缺失标的到同一目录
            archive = _find_archive(raw_root, trade_date)
            _extract_tickers_from_7z(archive, missing, extracted_dir)
            available = [t for t in tickers if (extracted_dir / t).is_dir()]
        _run_on_dir(extracted_dir, available)
    else:
        archive = _find_archive(raw_root, trade_date)
        with tempfile.TemporaryDirectory(prefix=f"l2_{trade_date:%Y%m%d}_") as tmp:
            tmp_dir = Path(tmp)
            available = _extract_tickers_from_7z(archive, tickers, tmp_dir)
            _run_on_dir(tmp_dir, available)

    for st in stats_list:
        print(
            f"    {st.ticker} ({st.market}): "
            f"raw_ord={st.raw_orders:,} raw_trd={st.raw_trades:,} -> "
            f"events={st.output_events:,} snaps={st.output_snapshots:,} | "
            f"U_ok={st.converted_best_price_orders} U_drop={st.dropped_best_price_empty} "
            f"mkt_drop={st.dropped_market_orders} status_drop={st.dropped_status_records}",
            flush=True,
        )
    return stats_list


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="清洗 QDC cn_tick_l2 7z/CSV 并落盘为标准 Parquet 资产表"
    )
    parser.add_argument(
        "--dates",
        nargs="+",
        default=list(DEFAULT_DATES),
        help="交易日列表（YYYYMMDD 或 YYYY-MM-DD）",
    )
    parser.add_argument(
        "--tickers",
        nargs="+",
        default=list(DEFAULT_TICKERS),
        help="标的列表（如 000001.SZ 159915.SZ 600000.SH）",
    )
    parser.add_argument(
        "--data-root",
        type=Path,
        default=DEFAULT_DATA_ROOT,
        help="Quant_Data 根目录（默认 $QUANT_DATA_ROOT）",
    )
    parser.add_argument(
        "--raw-root",
        type=Path,
        default=None,
        help="原始 cn_tick_l2 目录（默认 <data-root>/raw/QDCData/cn_tick_l2）",
    )
    parser.add_argument(
        "--extracted-dir",
        type=Path,
        default=None,
        help="可选：单日已解压目录（仅在 --dates 只有一个日期时生效）",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="覆盖已有 Parquet 输出",
    )
    parser.add_argument(
        "--compression",
        default="zstd",
        choices=("zstd", "snappy", "gzip"),
        help="Parquet 压缩算法（默认 zstd）",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    data_root: Path = args.data_root
    raw_root: Path = args.raw_root or (data_root / "raw" / "QDCData" / "cn_tick_l2")
    dates = [_parse_date(d) for d in args.dates]
    tickers = [t.strip().upper() for t in args.tickers]

    if args.extracted_dir is not None and len(dates) != 1:
        raise ValueError("--extracted-dir can only be used with a single --dates entry")

    print(
        f"开始清洗落盘: {len(dates)} 天 × {len(tickers)} 标的 -> {data_root}/asset/",
        flush=True,
    )
    for d in dates:
        process_day(
            d,
            tickers,
            raw_root=raw_root,
            data_root=data_root,
            extracted_dir=args.extracted_dir,
            overwrite=args.overwrite,
            compression=args.compression,
        )


if __name__ == "__main__":
    main()
