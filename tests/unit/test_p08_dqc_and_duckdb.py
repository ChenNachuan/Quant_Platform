"""P08 counterexamples and tests for DQC issue lifecycle, hash conflicts, and DuckDB catalog."""

from __future__ import annotations

from datetime import date
import json

import pandas as pd
import pytest

from data.data_api import DataAPI
from data.dqc.issue import (
    DQCIssue,
    issue_updates_path,
    load_issues,
    save_issues,
)


def _sample_issue(
    *,
    issue_id: str,
    trade_date: str = "2025-01-02",
    asset_type: str = "cn_stock_bars_daily",
    rule_id: str = "R_COMPLETENESS",
    extra_key: str = "",
    status: str = "open",
) -> DQCIssue:
    return DQCIssue(
        issue_id=issue_id,
        run_id="run-1",
        created_at="2025-01-02T00:00:00+00:00",
        asset_type=asset_type,
        trade_date=trade_date,
        source="tushare",
        secondary_source=None,
        category="completeness",
        severity="error",
        rule_id=rule_id,
        rule_name=rule_id,
        description=f"desc {extra_key}",
        failing_count=5,
        sample_tickers=["000001.SZ"],
        suggested_action="refetch",
        action_params={"extra_key": extra_key} if extra_key else {},
        status=status,
    )


def test_p08_save_issues_detects_hash_collision_conflict(tmp_path) -> None:
    """Counterexample: same issue_id with different business key must raise ValueError."""
    i1 = _sample_issue(
        issue_id="DQC-20250102-cn_stock_bars_daily-R1-abcd", rule_id="R1"
    )
    i2 = _sample_issue(
        issue_id="DQC-20250102-cn_stock_bars_daily-R1-abcd", rule_id="R2"
    )
    save_issues([i1], data_root=tmp_path)
    # Identical business key is idempotent
    save_issues([i1], data_root=tmp_path)
    assert len(load_issues(data_root=tmp_path)) == 1

    # Different business key sharing same short hash must fail explicitly
    with pytest.raises(ValueError, match="conflict"):
        save_issues([i2], data_root=tmp_path)


def test_p08_out_of_order_updates_do_not_regress_state(tmp_path) -> None:
    """Counterexample: older revision update arriving later must not regress status."""
    from data.dqc.issue import merge_by_issue_id_and_revision

    i1 = _sample_issue(issue_id="DQC-20250102-cn_stock_bars_daily-R1-1111")
    save_issues([i1], data_root=tmp_path)

    upd_file = issue_updates_path(tmp_path)
    upd_file.parent.mkdir(parents=True, exist_ok=True)
    # Revision 2 (resolved) written first, then stale revision 1 (open) written after
    updates = [
        {
            "issue_id": i1.issue_id,
            "revision": 2,
            "status": "resolved",
            "resolution": "fixed",
        },
        {
            "issue_id": i1.issue_id,
            "revision": 1,
            "status": "open",
            "resolution": "stale",
        },
    ]
    upd_file.write_text(
        "\n".join(json.dumps(u) for u in updates) + "\n", encoding="utf-8"
    )

    loaded = load_issues(data_root=tmp_path, merge_updates=True)
    assert len(loaded) == 1
    assert loaded[0].status == "resolved"
    assert loaded[0].resolution == "fixed"

    merged = merge_by_issue_id_and_revision([i1], updates)
    assert merged[0].status == "resolved"


def test_p08_recheck_blocks_close_when_rule_still_fails(tmp_path) -> None:
    """Counterexample: refetch succeeded but exact asset/date/rule recheck failed."""
    from data.dqc.issue import recheck_exact_asset_date_rule

    i1 = _sample_issue(
        issue_id="DQC-20250102-cn_stock_bars_daily-R1-2222",
        trade_date="2025-01-02",
        asset_type="cn_stock_bars_daily",
        rule_id="R1",
    )
    res_fail = recheck_exact_asset_date_rule(
        i1,
        recheck_trade_date="2025-01-02",
        recheck_asset_type="cn_stock_bars_daily",
        recheck_rule_id="R1",
        retry_completed=True,
        recheck_passed=False,
    )
    assert res_fail["can_close"] is False
    assert res_fail["status"] == "open"

    res_wrong_rule = recheck_exact_asset_date_rule(
        i1,
        recheck_trade_date="2025-01-02",
        recheck_asset_type="cn_stock_bars_daily",
        recheck_rule_id="R_OTHER",
        retry_completed=True,
        recheck_passed=True,
    )
    assert res_wrong_rule["can_close"] is False

    res_ok = recheck_exact_asset_date_rule(
        i1,
        recheck_trade_date="2025-01-02",
        recheck_asset_type="cn_stock_bars_daily",
        recheck_rule_id="R1",
        retry_completed=True,
        recheck_passed=True,
    )
    assert res_ok["can_close"] is True
    assert res_ok["status"] == "resolved"


def test_p08_duckdb_catalog_incremental_refresh_and_parity(tmp_path) -> None:
    """Verify incremental partitions, view refresh, idempotent registration, and parquet parity."""
    bars_dir = tmp_path / "asset" / "cn_stock_bars_daily"
    bars_dir.mkdir(parents=True, exist_ok=True)
    df1 = pd.DataFrame(
        {
            "date": [date(2025, 1, 2)],
            "ticker": ["000001.SZ"],
            "open": [10.0],
            "high": [10.5],
            "low": [9.8],
            "close": [10.2],
            "volume": [1000.0],
            "amount": [10200.0],
            "adjfactor": [1.0],
        }
    )
    df1.to_parquet(bars_dir / "2025-01-02.parquet", index=False)

    api = DataAPI(data_root=tmp_path)
    try:
        api.register_views()
        api.register_views()  # idempotent duplicate registration

        # Incremental partition added
        df2 = df1.copy()
        df2["date"] = [date(2025, 1, 3)]
        df2["close"] = [10.8]
        df2.to_parquet(bars_dir / "2025-01-03.parquet", index=False)
        api.register_views()

        view_df = api.query(
            "SELECT date, ticker, close FROM asset.cn_stock_bars_daily ORDER BY date, ticker"
        )
    finally:
        api.close()

    # Concurrent read-only connection
    ro_api = DataAPI(data_root=tmp_path, read_only=True)
    try:
        ro_df = ro_api.query(
            "SELECT date, ticker, close FROM asset.cn_stock_bars_daily ORDER BY date, ticker"
        )
    finally:
        ro_api.close()

    pq_df = pd.concat([df1, df2], ignore_index=True)[["date", "ticker", "close"]]
    view_df["date"] = pd.to_datetime(view_df["date"]).dt.date
    ro_df["date"] = pd.to_datetime(ro_df["date"]).dt.date
    pd.testing.assert_frame_equal(pq_df, view_df)
    pd.testing.assert_frame_equal(pq_df, ro_df)
