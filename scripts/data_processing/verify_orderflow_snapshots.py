#!/usr/bin/env python3
"""将落盘的 Parquet 订单流事件喂入 Quant_cpp ``orderflow_verify_snapshots``，
并与 ``cn_stock_orderflow_snapshots`` 十档定点快照逐档对拍。

所有临时 ``.bin`` / ``.txt`` / ``.csv`` 均写在系统临时目录，结束后自动清理，
``$QUANT_DATA_ROOT/asset/`` 下始终仅保留规范 Parquet。
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.asset_rules import validate_etf_ticker, validate_stock_ticker  # noqa: E402
from data.orderflow_export import export_parquet_ticker_to_bin  # noqa: E402
from data.storage_schema import PARTITION_PATHS  # noqa: E402


def _asset_domain(ticker: str) -> str:
    if validate_etf_ticker(ticker):
        return "etf"
    if validate_stock_ticker(ticker):
        return "stock"
    raise ValueError(f"Ticker {ticker!r} is neither a valid CN stock nor ETF")


DEFAULT_DATA_ROOT = Path(
    os.environ.get("QUANT_DATA_ROOT", "/Users/nachuan/Documents/Quant_Data")
)
DEFAULT_CLI_BIN = Path(
    "/Users/nachuan/Documents/Quant_cpp/build/libs/orderflow_engine/benchmarks/orderflow_verify_snapshots"
)

OPEN_CONT_NS = 93_000_000 * 1_000_000  # 09:30:00.000
CLOSE_AUCT_NS = 145_700_000 * 1_000_000  # 14:57:00.000


def _iso_date(token: str) -> str:
    s = token.strip().replace("-", "")
    return datetime.strptime(s, "%Y%m%d").date().isoformat()


def verify_ticker(
    iso_date: str,
    ticker: str,
    *,
    data_root: Path,
    cli_bin: Path,
) -> dict[str, object]:
    dom = _asset_domain(ticker)
    events_pq = data_root / PARTITION_PATHS[f"cn_{dom}_orderflow_events"].format(
        date=iso_date
    )
    snaps_pq = data_root / PARTITION_PATHS[f"cn_{dom}_orderflow_snapshots"].format(
        date=iso_date
    )
    if not events_pq.exists() or not snaps_pq.exists():
        raise FileNotFoundError(
            f"Parquet missing for {iso_date}: {events_pq} / {snaps_pq}"
        )

    snap_tbl = pq.read_table(snaps_pq, filters=[("ticker", "==", ticker)])
    snap_df = snap_tbl.to_pandas().sort_values("timestamp").reset_index(drop=True)
    if snap_df.empty:
        raise ValueError(f"No snapshots found for {ticker} on {iso_date}")

    with tempfile.TemporaryDirectory(prefix=f"of_verify_{ticker}_") as tmp:
        tmp_dir = Path(tmp)
        bin_path = tmp_dir / f"{ticker}.bin"
        ts_path = tmp_dir / f"{ticker}.ts.txt"
        out_csv = tmp_dir / f"{ticker}.rebuilt.csv"

        n_events = export_parquet_ticker_to_bin(events_pq, ticker, bin_path)
        ts_path.write_text(
            "\n".join(str(int(x)) for x in snap_df["timestamp"].tolist()) + "\n",
            encoding="utf-8",
        )

        proc = subprocess.run(
            [
                str(cli_bin),
                "--events",
                str(bin_path),
                "--timestamps",
                str(ts_path),
                "--out",
                str(out_csv),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        cli_summary = proc.stdout.strip()
        rebuilt = pd.read_csv(out_csv)

    # 聚焦连续竞价时段 (09:30:00 <= ts < 14:57:00) 做十档对拍
    cont_mask = (snap_df["timestamp"] >= OPEN_CONT_NS) & (
        snap_df["timestamp"] < CLOSE_AUCT_NS
    )
    g = snap_df.loc[cont_mask].reset_index(drop=True)
    r = rebuilt.loc[cont_mask].reset_index(drop=True)

    n_cont = len(g)
    if n_cont == 0:
        return {"ticker": ticker, "date": iso_date, "n_cont": 0, "cli": cli_summary}

    bbo_price_match = (
        (g["bid_price_1"] == r["bid_price_1"]) & (g["ask_price_1"] == r["ask_price_1"])
    ).mean()
    bbo_full_match = (
        (g["bid_price_1"] == r["bid_price_1"])
        & (g["bid_volume_1"] == r["bid_volume_1"])
        & (g["ask_price_1"] == r["ask_price_1"])
        & (g["ask_volume_1"] == r["ask_volume_1"])
    ).mean()

    l5_match = np.ones(n_cont, dtype=bool)
    l10_match = np.ones(n_cont, dtype=bool)
    for lvl in range(1, 11):
        m = (
            (g[f"bid_price_{lvl}"] == r[f"bid_price_{lvl}"])
            & (g[f"bid_volume_{lvl}"] == r[f"bid_volume_{lvl}"])
            & (g[f"ask_price_{lvl}"] == r[f"ask_price_{lvl}"])
            & (g[f"ask_volume_{lvl}"] == r[f"ask_volume_{lvl}"])
        ).to_numpy()
        if lvl <= 5:
            l5_match &= m
        l10_match &= m

    is_good_rate = (r["is_good"] == 1).mean()
    clean_ob_rate = (r["ob_state"] == 0).mean()

    return {
        "date": iso_date,
        "ticker": ticker,
        "events": n_events,
        "cont_snaps": n_cont,
        "is_good": f"{is_good_rate:.1%}",
        "ob_clean": f"{clean_ob_rate:.1%}",
        "bbo_px": f"{bbo_price_match:.2%}",
        "bbo_pv": f"{bbo_full_match:.2%}",
        "l5_pv": f"{l5_match.mean():.2%}",
        "l10_pv": f"{l10_match.mean():.2%}",
        "cli": cli_summary,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="使用 Quant_cpp orderflow_verify_snapshots 对 Parquet 事件流做十档对拍"
    )
    parser.add_argument(
        "--date", required=True, help="交易日（YYYYMMDD 或 YYYY-MM-DD）"
    )
    parser.add_argument(
        "--tickers",
        nargs="+",
        required=True,
        help="待对拍标的列表",
    )
    parser.add_argument("--data-root", type=Path, default=DEFAULT_DATA_ROOT)
    parser.add_argument("--cli-bin", type=Path, default=DEFAULT_CLI_BIN)
    args = parser.parse_args()

    iso_date = _iso_date(args.date)
    if not args.cli_bin.exists():
        raise FileNotFoundError(
            f"C++ CLI binary not found: {args.cli_bin}. Please build Quant_cpp first."
        )

    rows = []
    for t in args.tickers:
        res = verify_ticker(
            iso_date,
            t.strip().upper(),
            data_root=args.data_root,
            cli_bin=args.cli_bin,
        )
        rows.append(res)
        print(
            f"[{res['date']}] {res['ticker']}: "
            f"events={res['events']:,} cont_snaps={res['cont_snaps']:,} | "
            f"is_good={res['is_good']} ob_clean={res['ob_clean']} | "
            f"BBO价={res['bbo_px']} BBO价量={res['bbo_pv']} "
            f"前5档={res['l5_pv']} 前10档={res['l10_pv']}",
            flush=True,
        )
        print(f"    C++: {res['cli']}", flush=True)


if __name__ == "__main__":
    main()
