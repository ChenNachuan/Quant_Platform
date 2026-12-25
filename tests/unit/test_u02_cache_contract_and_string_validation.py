"""U02 counterexamples & regression tests: cache contract versioning and
null/empty ticker & exchange_trade_key validation.
"""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from core.config import use_data_root
from factor_library.stock.orderflow_microstructure import MICROSTRUCTURE_FACTOR_VERSION
from scripts.data_processing.build_orderflow_l2 import process_day
from scripts.factors.build_l2_microstructure_factors import (
    main as build_l2_main,
    process_single_day,
)
from tests.unit.test_s02_orderflow_production import _write_raw_ticker_csvs


def _setup_days(tmp_path: Path, dates: tuple[date, ...]) -> Path:
    data_root = tmp_path / "quant_data"
    raw_root = tmp_path / "raw"
    for dt_val in dates:
        day_dir = tmp_path / f"extracted_{dt_val:%Y%m%d}"
        _write_raw_ticker_csvs(day_dir, "000001.SZ")
        process_day(
            dt_val,
            tickers=["000001.SZ"],
            raw_root=raw_root,
            data_root=data_root,
            output_root=None,
            extracted_dir=day_dir,
            overwrite=True,
        )
    return data_root


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _run_build_l2(argv: list[str], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["build_l2_microstructure_factors.py", *argv])
    build_l2_main()


def test_u02_legacy_cache_without_contract_version_is_invalidated_and_revalidated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Legacy ea43df8 cache (missing cache_contract_version) with mismatched trades
    date must be invalidated on --resume and fail T02 validation instead of reusing
    the corrupted cached active_buy_ratio.
    """
    data_root = _setup_days(tmp_path, (date(2025, 1, 2), date(2025, 1, 3)))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
    tr_03 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-03.parquet"

    # Simulate ea43df8 corrupted trades (2025-01-03 trades written into 2025-01-02)
    df_03 = pd.read_parquet(tr_03)
    df_03["aggressor_side"] = 1
    df_03.to_parquet(tr_02, index=False)

    # Simulate legacy ea43df8 cache file + meta.json without cache_contract_version
    cache_dir = (
        data_root
        / "factors"
        / "daily"
        / f"_l2_micro_cache_v{MICROSTRUCTURE_FACTOR_VERSION}"
    )
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_pq = cache_dir / "2025-01-02.parquet"
    cache_meta = cache_dir / "2025-01-02.meta.json"
    pd.DataFrame(
        {
            "date": [pd.Timestamp("2025-01-02")],
            "ticker": ["000001.SZ"],
            "l2_active_buy_ratio": [1.0],
        }
    ).to_parquet(cache_pq, index=False)
    cache_meta.write_text(
        json.dumps(
            {
                "version": MICROSTRUCTURE_FACTOR_VERSION,
                "date": "2025-01-02",
                "snapshot_interval_ms": 3_000,
                "tick_size": 100,
                "events_fp": _sha256(ev_02),
                "trades_fp": _sha256(tr_02),
                "n_rows": 1,
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    with use_data_root(data_root):
        with pytest.raises(ValueError, match="trade_date"):
            _run_build_l2(
                [
                    "--start",
                    "2025-01-02",
                    "--end",
                    "2025-01-02",
                    "--resume",
                    "--workers",
                    "1",
                ],
                monkeypatch,
            )


def test_u02_valid_new_cache_reuses_and_empty_cache_cannot_bypass_u01(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Valid new-contract cache reuses (cached: 1, pending: 0); empty cache with
    non-empty events cannot bypass U01.
    """
    data_root = _setup_days(tmp_path, (date(2025, 1, 2),))
    with use_data_root(data_root):
        _run_build_l2(
            ["--start", "2025-01-02", "--end", "2025-01-02", "--workers", "1"],
            monkeypatch,
        )
        capsys.readouterr()

        _run_build_l2(
            [
                "--start",
                "2025-01-02",
                "--end",
                "2025-01-02",
                "--resume",
                "--workers",
                "1",
            ],
            monkeypatch,
        )
        out = capsys.readouterr().out
        assert "cached: 1, pending: 0" in out

        # Tamper cache to 0 rows while events is non-empty -> must NOT be reused
        cache_dir = (
            data_root
            / "factors"
            / "daily"
            / f"_l2_micro_cache_v{MICROSTRUCTURE_FACTOR_VERSION}"
        )
        cache_pq = cache_dir / "2025-01-02.parquet"
        pd.read_parquet(cache_pq).iloc[0:0].to_parquet(cache_pq, index=False)
        _run_build_l2(
            [
                "--start",
                "2025-01-02",
                "--end",
                "2025-01-02",
                "--resume",
                "--workers",
                "1",
            ],
            monkeypatch,
        )
        out2 = capsys.readouterr().out
        assert "cached: 0, pending: 1" in out2


def test_u02_null_or_empty_ticker_and_exchange_trade_key_fail_fast(
    tmp_path: Path,
) -> None:
    """Null/empty ticker in events or trades, and empty exchange_trade_key must fail fast."""
    data_root = _setup_days(tmp_path, (date(2025, 1, 2),))
    ev_02 = data_root / "asset" / "cn_stock_orderflow_events" / "2025-01-02.parquet"
    tr_02 = data_root / "asset" / "cn_stock_orderflow_trades" / "2025-01-02.parquet"
    orig_ev = pd.read_parquet(ev_02)
    orig_tr = pd.read_parquet(tr_02)

    # 1) Empty string exchange_trade_key in trades
    bad_tr = orig_tr.copy()
    bad_tr.loc[bad_tr.index[0], "exchange_trade_key"] = "   "
    bad_tr.to_parquet(tr_02, index=False)
    with pytest.raises(ValueError, match="exchange_trade_key"):
        process_single_day(ev_02)

    # 2) Empty string ticker in trades
    bad_tr2 = orig_tr.copy()
    bad_tr2.loc[bad_tr2.index[0], "ticker"] = ""
    bad_tr2.to_parquet(tr_02, index=False)
    with pytest.raises(ValueError, match="ticker"):
        process_single_day(ev_02)

    # Restore valid trades, test null/empty ticker in events
    orig_tr.to_parquet(tr_02, index=False)
    bad_ev = orig_ev.copy()
    bad_ev.loc[bad_ev.index[0], "ticker"] = ""
    bad_ev.to_parquet(ev_02, index=False)
    with pytest.raises(ValueError, match="ticker"):
        process_single_day(ev_02)
