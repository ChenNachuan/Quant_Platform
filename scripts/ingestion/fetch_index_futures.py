#!/usr/bin/env python3
"""Pull CFFEX stock index futures (IF/IC/IM/IH) from StraightFlush and land canonical asset tables.

Writes schema-validated Parquet tables atomically via ``data.storage_ops.write_parquet_atomic``:
- ``asset/cn_futures_contract_specs/contract_specs.parquet``
- ``asset/cn_futures_continuous/{IF,IC,IM,IH}.parquet``
- ``asset/cn_futures_bars_daily/{date}.parquet``
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import re
import sys
from pathlib import Path
from typing import Any

import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.config import get_data_root, load_secrets  # noqa: E402
from data.adapters.straightflush_adapter import StraightFlushAdapter  # noqa: E402
from data.storage_ops import write_parquet_atomic  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

INDEX_FUTURES_SYMBOLS: tuple[str, ...] = ("IF", "IC", "IM", "IH")
_CFE_TO_CFFEX_RE = re.compile(r"^([A-Z]{1,2}\d{4})\.CFE\Z")
_MAIN_CONT_THSCODE = {sym: f"{sym}ZL.CFE" for sym in INDEX_FUTURES_SYMBOLS}


def _to_cffex_ticker(thscode: str) -> str | None:
    s = str(thscode).strip().upper()
    m = _CFE_TO_CFFEX_RE.match(s)
    if m:
        return f"{m.group(1)}.CFFEX"
    if re.match(r"^[A-Z]{1,2}\d{4}\.CFFEX\Z", s):
        return s
    return None


def _ensure_token(env_path: Path | None = None) -> None:
    if os.environ.get("STRIGHT_FLUSH_TOKEN"):
        return
    candidates = [
        env_path,
        Path("config/.env"),
        Path("/Users/nachuan/Documents/Quant/config/.env"),
    ]
    for path in candidates:
        if path is not None and path.exists():
            secrets = load_secrets(str(path))
            if secrets.get("STRIGHT_FLUSH_TOKEN"):
                os.environ["STRIGHT_FLUSH_TOKEN"] = secrets["STRIGHT_FLUSH_TOKEN"]
                return
    raise RuntimeError("STRIGHT_FLUSH_TOKEN not found in environment or config/.env")


def _fetch_all_contracts(
    adapter: StraightFlushAdapter, limit: int = 500
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        payload = adapter._request_json(
            "/api/futures/contracts/list",
            params={"limit": limit, "offset": offset},
        )
        batch = (payload.get("data") or {}).get("item") or []
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
    return rows


def _fetch_daily_bars(
    adapter: StraightFlushAdapter,
    thscode: str,
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    start_ms = int(dt.datetime.fromisoformat(start_date).timestamp() * 1000)
    end_ms = int(
        dt.datetime.fromisoformat(end_date)
        .replace(hour=23, minute=59, second=59)
        .timestamp()
        * 1000
    )
    payload = adapter._request_json(
        "/api/futures/prices/daily",
        params={
            "thscode": thscode,
            "start": start_ms,
            "end": end_ms,
            "time_period": "day_1",
        },
    )
    items = (payload.get("data") or {}).get("item") or []
    if not items:
        return pd.DataFrame()
    df = pd.DataFrame(items)
    # StraightFlush millisecond timestamps are CST midnight or UTC midnight; normalize to YYYY-MM-DD
    ts = pd.to_datetime(df["timestamp"], unit="ms", utc=True).dt.tz_convert(
        "Asia/Shanghai"
    )
    df["trade_date"] = ts.dt.strftime("%Y-%m-%d")
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df["open"] = pd.to_numeric(df["open_price"], errors="coerce").astype("float64")
    df["high"] = pd.to_numeric(df["high_price"], errors="coerce").astype("float64")
    df["low"] = pd.to_numeric(df["low_price"], errors="coerce").astype("float64")
    df["close"] = pd.to_numeric(df["close_price"], errors="coerce").astype("float64")
    df["settle"] = df["close"]
    df["volume"] = (
        pd.to_numeric(df["volume"], errors="coerce").fillna(0).astype("int64")
    )
    df["amount"] = (
        pd.to_numeric(df["turnover"], errors="coerce").fillna(0.0).astype("float64")
    )
    df["open_interest"] = (
        pd.to_numeric(df["open_interest"], errors="coerce").fillna(0).astype("int64")
    )
    df = df.dropna(subset=["open", "high", "low", "close"])
    df = df.loc[
        (df["open"] > 0) & (df["high"] > 0) & (df["low"] > 0) & (df["close"] > 0)
    ]
    return df.drop_duplicates(subset=["trade_date"], keep="last").sort_values(
        "trade_date"
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch CFFEX stock index futures from StraightFlush"
    )
    parser.add_argument("--start", default="2018-01-01")
    parser.add_argument("--end", default=dt.date.today().isoformat())
    parser.add_argument("--skip-contract-bars", action="store_true")
    args = parser.parse_args(argv)

    _ensure_token()
    adapter = StraightFlushAdapter()
    data_root = get_data_root()

    # 1. Varieties metadata (multiplier, tick_size, margin_rate)
    v_payload = adapter._request_json("/api/futures/varieties/list")
    v_items = (v_payload.get("data") or {}).get("item") or []
    var_map: dict[str, dict[str, Any]] = {
        str(x["variety_code"]).upper(): x
        for x in v_items
        if str(x.get("variety_code", "")).upper() in INDEX_FUTURES_SYMBOLS
    }
    logger.info("Loaded %d index futures varieties: %s", len(var_map), sorted(var_map))

    # 2. Contract specs (cn_futures_contract_specs/contract_specs.parquet)
    all_contracts = _fetch_all_contracts(adapter)
    today = pd.Timestamp(dt.date.today())
    spec_rows: list[dict[str, Any]] = []
    target_contracts: list[tuple[str, str]] = []
    for item in all_contracts:
        var = str(item.get("variety_code", "")).upper()
        if var not in INDEX_FUTURES_SYMBOLS:
            continue
        thscode = str(item.get("thscode", "")).strip()
        ticker = _to_cffex_ticker(thscode)
        if not ticker:
            continue
        v_info = var_map.get(var, {})
        list_date = pd.to_datetime(item.get("list_date"), errors="coerce")
        expire_date = pd.to_datetime(
            item.get("last_trade_date") or item.get("end_date"), errors="coerce"
        )
        if pd.isna(list_date) or pd.isna(expire_date):
            continue
        delivery_month = ticker.split(".")[0][len(var) :]
        spec_rows.append(
            {
                "ticker": ticker,
                "symbol": var,
                "exchange": "CFFEX",
                "contract_multiplier": float(
                    v_info.get("contract_multiplier") or 300.0
                ),
                "price_tick": float(v_info.get("tick_size") or 0.2),
                "list_date": list_date,
                "expire_date": expire_date,
                "delivery_month": delivery_month,
                "price_limit_pct": 0.10,
                "margin_rate": float(v_info["margin_rate"])
                if v_info.get("margin_rate") is not None
                else None,
                "trading_hours": "09:30-11:30,13:00-15:00",
                "is_active": bool(expire_date >= today),
            }
        )
        target_contracts.append((thscode, ticker))

    if spec_rows:
        specs_df = (
            pd.DataFrame(spec_rows)
            .drop_duplicates(subset=["ticker"], keep="last")
            .sort_values("ticker")
        )
        specs_path = (
            data_root / "asset" / "cn_futures_contract_specs" / "contract_specs.parquet"
        )
        write_parquet_atomic(
            specs_df.reset_index(drop=True),
            specs_path,
            table="cn_futures_contract_specs",
            source_tag="straightflush",
        )
        logger.info("Wrote %d contract specs -> %s", len(specs_df), specs_path)

    # 3. Main continuous contracts (cn_futures_continuous/{symbol}.parquet)
    for sym in INDEX_FUTURES_SYMBOLS:
        thscode = _MAIN_CONT_THSCODE[sym]
        df = _fetch_daily_bars(adapter, thscode, args.start, args.end)
        if df.empty:
            logger.warning("No continuous bars returned for %s (%s)", sym, thscode)
            continue
        cont_df = df[
            [
                "trade_date",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "open_interest",
                "settle",
            ]
        ].copy()
        cont_df.insert(1, "dominant_contract", f"{sym}9999.CFFEX")
        cont_df["adjfactor"] = 1.0
        cont_path = data_root / "asset" / "cn_futures_continuous" / f"{sym}.parquet"
        write_parquet_atomic(
            cont_df.reset_index(drop=True),
            cont_path,
            table="cn_futures_continuous",
            source_tag="straightflush",
        )
        logger.info(
            "Wrote %d continuous bars (%s -> %s) -> %s",
            len(cont_df),
            cont_df["trade_date"].min().date(),
            cont_df["trade_date"].max().date(),
            cont_path,
        )

    # 4. Individual contract daily bars partitioned by trade_date
    if not args.skip_contract_bars and target_contracts:
        all_parts: list[pd.DataFrame] = []
        for thscode, ticker in target_contracts:
            df = _fetch_daily_bars(adapter, thscode, args.start, args.end)
            if df.empty:
                continue
            part = df[
                [
                    "trade_date",
                    "open",
                    "high",
                    "low",
                    "close",
                    "settle",
                    "volume",
                    "amount",
                    "open_interest",
                ]
            ].copy()
            part.insert(0, "ticker", ticker)
            part["quality_flag"] = 0
            all_parts.append(part)
        if all_parts:
            full_bars = pd.concat(all_parts, ignore_index=True)
            full_bars = full_bars.drop_duplicates(
                subset=["ticker", "trade_date"], keep="last"
            )
            out_dir = data_root / "asset" / "cn_futures_bars_daily"
            n_files = 0
            for td, grp in full_bars.groupby("trade_date", sort=True):
                day_str = pd.Timestamp(td).strftime("%Y-%m-%d")
                write_parquet_atomic(
                    grp.sort_values("ticker").reset_index(drop=True),
                    out_dir / f"{day_str}.parquet",
                    table="cn_futures_bars_daily",
                    source_tag="straightflush",
                )
                n_files += 1
            logger.info(
                "Wrote %d daily partitions (%d rows) -> %s",
                n_files,
                len(full_bars),
                out_dir,
            )


if __name__ == "__main__":
    main()
