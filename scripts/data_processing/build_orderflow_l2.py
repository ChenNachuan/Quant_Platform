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
import re
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import date, datetime
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import pandas as pd  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from core.asset_rules import validate_etf_ticker, validate_stock_ticker  # noqa: E402
from data.orderflow_cleaner import (  # noqa: E402
    TRADES_COLUMNS,
    CleaningStats,
    clean_ticker_directory_with_trades,
)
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
_ARCHIVE_DATE_RE = re.compile(r"^(\d{8})\.7z$")
_ORDERFLOW_TABLES = (
    "cn_stock_orderflow_events",
    "cn_stock_orderflow_trades",
    "cn_stock_orderflow_snapshots",
    "cn_etf_orderflow_events",
    "cn_etf_orderflow_snapshots",
)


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


def discover_archive_dates(raw_root: Path, year: int) -> list[date]:
    """发现指定年份三种约定目录布局中的日级 L2 归档。"""
    found: set[date] = set()
    for archive in raw_root.rglob("*.7z"):
        match = _ARCHIVE_DATE_RE.match(archive.name)
        if match is None:
            continue
        try:
            trade_date = _parse_date(match.group(1))
        except ValueError:
            continue
        if trade_date.year != year:
            continue
        relative = archive.relative_to(raw_root)
        ymd = trade_date.strftime("%Y%m%d") + ".7z"
        ym = trade_date.strftime("%Y%m")
        layouts = {
            Path(str(year)) / ym / ymd,
            Path(ym) / ymd,
            Path(ymd),
        }
        if relative in layouts:
            found.add(trade_date)
    return sorted(found)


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


def _extract_all_from_7z(archive: Path, dest_dir: Path) -> None:
    """完整解压一个交易日归档，供全市场模式只解压一次。"""
    dest_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.run(
        ["bsdtar", "-xf", str(archive), "-C", str(dest_dir)],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"bsdtar failed for {archive} (rc={proc.returncode}): {proc.stderr.strip()}"
        )


def discover_archive_tickers(extracted_dir: Path) -> list[str]:
    """返回完整归档顶层目录中可处理的股票和 ETF 标的。"""
    if not extracted_dir.is_dir():
        return []
    return sorted(
        entry.name.upper()
        for entry in extracted_dir.iterdir()
        if entry.is_dir()
        and (
            validate_stock_ticker(entry.name.upper())
            or validate_etf_ticker(entry.name.upper())
        )
    )


def _output_path(
    output_root: Path | None, data_root: Path, table: str, iso_date: str
) -> Path:
    if output_root is not None:
        return output_root / table / f"{iso_date}.parquet"
    return data_root / PARTITION_PATHS[table].format(date=iso_date)


def link_output_root_to_asset(
    data_root: Path, output_root: Path, *, overwrite: bool = False
) -> None:
    """迁移资产表后以符号链接将标准 asset 路径指向外部存储。"""
    asset_root = data_root / "asset"
    for table in _ORDERFLOW_TABLES:
        source_dir = asset_root / table
        destination_dir = output_root / table
        destination_dir.mkdir(parents=True, exist_ok=True)
        if source_dir.is_symlink():
            if source_dir.resolve() != destination_dir.resolve():
                source_dir.unlink()
                source_dir.symlink_to(
                    destination_dir.resolve(), target_is_directory=True
                )
            continue
        if source_dir.exists():
            for source_file in source_dir.rglob("*.parquet"):
                relative = source_file.relative_to(source_dir)
                destination_file = destination_dir / relative
                destination_file.parent.mkdir(parents=True, exist_ok=True)
                if destination_file.exists() and not overwrite:
                    if destination_file.stat().st_mtime > source_file.stat().st_mtime:
                        source_file.unlink()
                        continue
                shutil.move(str(source_file), str(destination_file))
            for child_dir in sorted(
                (path for path in source_dir.rglob("*") if path.is_dir()), reverse=True
            ):
                child_dir.rmdir()
            # Refuse to replace a directory containing non-Parquet material.
            if any(source_dir.iterdir()):
                raise RuntimeError(
                    f"Cannot replace non-empty asset directory {source_dir}; "
                    "only Parquet files are migrated automatically"
                )
            source_dir.rmdir()
        else:
            source_dir.parent.mkdir(parents=True, exist_ok=True)
        source_dir.symlink_to(destination_dir.resolve(), target_is_directory=True)


def _df_to_arrow(df: pd.DataFrame, table_name: str) -> pa.Table:
    """校验单只标的 DataFrame 并转换为对齐 trade_date 的 Arrow Table。"""
    checked = SCHEMA[table_name].validate(df)
    arrow_tbl = pa.Table.from_pandas(checked, preserve_index=False)
    if "trade_date" in arrow_tbl.schema.names:
        idx = arrow_tbl.schema.get_field_index("trade_date")
        arrow_tbl = arrow_tbl.set_column(
            idx,
            "trade_date",
            pa.array(checked["trade_date"].tolist(), type=pa.date32()),
        )
    return arrow_tbl


class _StreamingParquetGroupWriter:
    """按标的流式写入独立 Row Group，避免整日全市场 DataFrame 常驻内存。"""

    def __init__(
        self,
        out_path: Path,
        *,
        table_name: str,
        compression: str = "zstd",
    ) -> None:
        self.out_path = out_path
        self.table_name = table_name
        self.compression = compression
        self.tmp_path = out_path.with_suffix(out_path.suffix + ".tmp")
        self._writer: pq.ParquetWriter | None = None
        self._schema: pa.Schema | None = None
        self.total_rows: int = 0

    def write_frame(self, df: pd.DataFrame) -> None:
        if df.empty:
            return
        arrow_tbl = _df_to_arrow(df, self.table_name)
        if self._writer is None:
            self.out_path.parent.mkdir(parents=True, exist_ok=True)
            self._schema = arrow_tbl.schema
            self._writer = pq.ParquetWriter(
                self.tmp_path, self._schema, compression=self.compression
            )
        assert self._schema is not None
        self._writer.write_table(arrow_tbl.cast(self._schema))
        self.total_rows += len(df)

    def finalize(self, *, write_empty_trades: bool = False) -> int:
        if self._writer is None:
            if write_empty_trades and self.table_name == "cn_stock_orderflow_trades":
                empty_df = pd.DataFrame(
                    {
                        col: pd.Series(
                            dtype="object"
                            if col in ("ticker", "exchange_trade_key", "side_source")
                            else ("datetime64[ns]" if col == "trade_date" else "int64")
                        )
                        for col in TRADES_COLUMNS
                    }
                )
                arrow_tbl = _df_to_arrow(empty_df, self.table_name)
                self.out_path.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(arrow_tbl, self.tmp_path, compression=self.compression)
                os.replace(self.tmp_path, self.out_path)
            return 0
        self._writer.close()
        self._writer = None
        os.replace(self.tmp_path, self.out_path)
        return self.total_rows

    def abort(self) -> None:
        if self._writer is not None:
            self._writer.close()
            self._writer = None
        if self.tmp_path.exists():
            self.tmp_path.unlink()


def _write_grouped_parquet_atomic(
    frames_by_ticker: list[tuple[str, pd.DataFrame]],
    out_path: Path,
    *,
    table_name: str,
    compression: str = "zstd",
) -> int:
    """校验每只标的 DataFrame 并按标的分 Row Group 原子落盘。"""
    stream_writer = _StreamingParquetGroupWriter(
        out_path, table_name=table_name, compression=compression
    )
    try:
        for _ticker, df in frames_by_ticker:
            stream_writer.write_frame(df)
    except Exception:
        stream_writer.abort()
        raise
    return stream_writer.finalize()


def process_day(
    trade_date: date,
    tickers: list[str],
    *,
    raw_root: Path,
    data_root: Path,
    output_root: Path | None = None,
    extracted_dir: Path | None = None,
    all_tickers: bool = False,
    overwrite: bool = False,
    compression: str = "zstd",
) -> list[CleaningStats]:
    """处理单个交易日，按资产类别（stock / etf）分别落盘事件表与十档快照表。"""
    iso_date = trade_date.isoformat()
    requested_domains = (
        ("stock", "etf") if all_tickers else sorted({_asset_domain(t) for t in tickers})
    )
    if not overwrite:
        existing = all(
            _output_path(
                output_root, data_root, f"cn_{dom}_orderflow_{kind}", iso_date
            ).exists()
            for dom in requested_domains
            for kind in (
                ("events", "snapshots", "trades")
                if dom == "stock"
                else ("events", "snapshots")
            )
        )
        if existing:
            print(f"[{iso_date}] 已存在，跳过（使用 --overwrite 覆盖）", flush=True)
            return []

    t0 = time.perf_counter()
    stats_list: list[CleaningStats] = []

    def _run_on_dir(day_dir: Path, available_tickers: list[str]) -> None:
        domains_needed = sorted({_asset_domain(t) for t in available_tickers})
        if not domains_needed:
            print(f"[{iso_date}] 未发现有效股票或 ETF 目录，跳过", flush=True)
            return
        target_paths: dict[str, tuple[Path, ...]] = {}
        for dom in domains_needed:
            if dom == "stock":
                target_paths[dom] = (
                    _output_path(
                        output_root, data_root, "cn_stock_orderflow_events", iso_date
                    ),
                    _output_path(
                        output_root, data_root, "cn_stock_orderflow_snapshots", iso_date
                    ),
                    _output_path(
                        output_root, data_root, "cn_stock_orderflow_trades", iso_date
                    ),
                )
            else:
                target_paths[dom] = (
                    _output_path(
                        output_root, data_root, f"cn_{dom}_orderflow_events", iso_date
                    ),
                    _output_path(
                        output_root,
                        data_root,
                        f"cn_{dom}_orderflow_snapshots",
                        iso_date,
                    ),
                )
        if not overwrite:
            completed_domains = {
                dom
                for dom, paths in target_paths.items()
                if all(p.exists() for p in paths)
            }
            if completed_domains:
                available_tickers = [
                    ticker
                    for ticker in available_tickers
                    if _asset_domain(ticker) not in completed_domains
                ]
                domains_needed = sorted({_asset_domain(t) for t in available_tickers})
                if not domains_needed:
                    print(
                        f"[{iso_date}] 已存在，跳过（使用 --overwrite 覆盖）",
                        flush=True,
                    )
                    return
                target_paths = {dom: target_paths[dom] for dom in domains_needed}
        event_writers: dict[str, _StreamingParquetGroupWriter] = {}
        snap_writers: dict[str, _StreamingParquetGroupWriter] = {}
        trade_writers: dict[str, _StreamingParquetGroupWriter] = {}
        for dom in domains_needed:
            paths = target_paths[dom]
            if overwrite or not paths[0].exists():
                event_writers[dom] = _StreamingParquetGroupWriter(
                    paths[0],
                    table_name=f"cn_{dom}_orderflow_events",
                    compression=compression,
                )
            if overwrite or not paths[1].exists():
                snap_writers[dom] = _StreamingParquetGroupWriter(
                    paths[1],
                    table_name=f"cn_{dom}_orderflow_snapshots",
                    compression=compression,
                )
            if dom == "stock" and (overwrite or not paths[2].exists()):
                trade_writers[dom] = _StreamingParquetGroupWriter(
                    paths[2],
                    table_name="cn_stock_orderflow_trades",
                    compression=compression,
                )
        try:
            for ticker in sorted(available_tickers):
                t_dir = day_dir / ticker
                if not t_dir.is_dir():
                    continue
                dom = _asset_domain(ticker)
                ev_df, tr_df, sn_df, st = clean_ticker_directory_with_trades(
                    t_dir, ticker=ticker, trade_date=trade_date
                )
                if dom in event_writers:
                    event_writers[dom].write_frame(ev_df)
                if dom in snap_writers:
                    snap_writers[dom].write_frame(sn_df)
                if dom in trade_writers:
                    trade_writers[dom].write_frame(tr_df)
                stats_list.append(st)
        except Exception:
            for writer in (
                *event_writers.values(),
                *snap_writers.values(),
                *trade_writers.values(),
            ):
                writer.abort()
            raise

        elapsed = time.perf_counter() - t0
        for dom in domains_needed:
            paths = target_paths[dom]
            ev_path, sn_path = paths[0], paths[1]
            n_ev = event_writers[dom].finalize() if dom in event_writers else -1
            n_sn = snap_writers[dom].finalize() if dom in snap_writers else -1
            n_tr = (
                trade_writers[dom].finalize(write_empty_trades=True)
                if dom in trade_writers
                else -1
            )
            ev_mb = ev_path.stat().st_size / (1024 * 1024) if ev_path.exists() else 0
            sn_mb = sn_path.stat().st_size / (1024 * 1024) if sn_path.exists() else 0
            tr_info = f", trades={n_tr:,} -> {paths[2]}" if dom == "stock" else ""
            print(
                f"[{iso_date}][{dom}] 完成 ({elapsed:.1f}s): "
                f"events={n_ev:,} ({ev_mb:.2f} MB) -> {ev_path}, "
                f"snapshots={n_sn:,} ({sn_mb:.2f} MB) -> {sn_path}{tr_info}",
                flush=True,
            )

    if extracted_dir is not None and extracted_dir.is_dir():
        if all_tickers:
            available = discover_archive_tickers(extracted_dir)
        else:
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
            if all_tickers:
                _extract_all_from_7z(archive, tmp_dir)
                available = discover_archive_tickers(tmp_dir)
            else:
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
    parser.add_argument("--year", type=int, help="批量归档年份（如 2025）")
    parser.add_argument(
        "--all-dates",
        action="store_true",
        help="发现 --year 下所有 YYYYMMDD.7z 日级归档",
    )
    parser.add_argument(
        "--tickers",
        nargs="+",
        default=list(DEFAULT_TICKERS),
        help="标的列表（如 000001.SZ 159915.SZ 600000.SH）",
    )
    parser.add_argument(
        "--all-tickers",
        action="store_true",
        help="每个归档完整解压一次并处理其中所有有效股票和 ETF",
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
        "--output-root",
        type=Path,
        default=None,
        help="可选：外部 SSD 的订单流表根目录（直接包含 cn_*_orderflow_*）",
    )
    parser.add_argument(
        "--link-to-asset",
        action="store_true",
        help="迁移旧 asset 订单流 Parquet，并将 asset 表目录链接到 --output-root",
    )
    parser.add_argument(
        "--workers", type=int, default=1, help="按交易日并行的进程数（默认 1）"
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
    if args.all_dates:
        if args.year is None:
            raise ValueError("--all-dates requires --year")
        dates = discover_archive_dates(raw_root, args.year)
    else:
        dates = [_parse_date(d) for d in args.dates]
    tickers = [t.strip().upper() for t in args.tickers]

    if args.extracted_dir is not None and len(dates) != 1:
        raise ValueError("--extracted-dir can only be used with a single --dates entry")
    if args.all_tickers and args.extracted_dir is not None and len(dates) != 1:
        raise ValueError("--all-tickers with --extracted-dir requires one date")
    if args.workers < 1:
        raise ValueError("--workers must be at least 1")
    if args.link_to_asset and args.output_root is None:
        raise ValueError("--link-to-asset requires --output-root")
    if args.link_to_asset:
        link_output_root_to_asset(data_root, args.output_root, overwrite=args.overwrite)

    print(
        f"开始清洗落盘: {len(dates)} 天 × "
        f"{'全市场' if args.all_tickers else str(len(tickers)) + ' 标的'} -> "
        f"{args.output_root or data_root / 'asset'}/",
        flush=True,
    )
    kwargs = {
        "raw_root": raw_root,
        "data_root": data_root,
        "output_root": args.output_root,
        "extracted_dir": args.extracted_dir,
        "all_tickers": args.all_tickers,
        "overwrite": args.overwrite,
        "compression": args.compression,
    }
    if args.workers == 1:
        for d in dates:
            process_day(d, tickers, **kwargs)
    else:
        with ProcessPoolExecutor(max_workers=args.workers) as executor:
            futures = [
                executor.submit(process_day, d, tickers, **kwargs) for d in dates
            ]
            for future in futures:
                future.result()


if __name__ == "__main__":
    main()
