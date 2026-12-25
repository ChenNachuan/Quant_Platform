"""V06 counterexamples and integration tests for DQC recheck lifecycle and DuckDB locks."""

from __future__ import annotations

from datetime import date
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pytest

from data.data_api import DataAPI
from data.dqc.engine import BatchEvaluation, CheckResult
from data.dqc.issue import (
    DQCIssue,
    evaluate_and_persist_recheck,
    generate_cross_check_issues,
    generate_issues,
    load_issues,
    save_issues,
)
from data.ingestion import CrossCheckResult, MismatchDetail


def _make_check(
    *,
    rule_id: str,
    severity: str,
    action_taken: str,
    failing_count: int,
    total_rows: int = 100,
) -> CheckResult:
    mask = pd.Series([True] * failing_count + [False] * (total_rows - failing_count))
    return CheckResult(
        rule_id=rule_id,
        rule_name=rule_id,
        dimension="completeness",
        severity=severity,
        action_taken=action_taken,
        total_rows=total_rows,
        failing_rows=mask,
        failing_rate=failing_count / total_rows,
        sample_tickers=["000001.SZ"] if failing_count > 0 else [],
        sample_values=[],
    )


def _make_batch(
    results: list[CheckResult],
    *,
    batch_status: str,
    reject_reason: str | None = None,
) -> BatchEvaluation:
    hard = [r for r in results if r.severity == "HARD"]
    soft = [r for r in results if r.severity == "SOFT"]
    n = results[0].total_rows if results else 0
    drop_mask = (
        results[0].failing_rows
        if results and results[0].action_taken == "drop"
        else pd.Series([False] * n)
    )
    flagged = (
        results[0].failing_count if results and results[0].action_taken == "flag" else 0
    )
    return BatchEvaluation(
        hard_results=hard,
        soft_results=soft,
        rows_to_drop=drop_mask,
        quality_flag=pd.Series([0] * n, dtype="int64"),
        warnings=([f"escalated_alarm:{results[0].rule_id}"] if flagged > 0 else []),
        batch_status=batch_status,
        reject_reason=reject_reason,
        flagged_count=flagged,
    )


def test_v06_recheck_flow_blocks_close_when_rule_fails_after_refetch(
    tmp_path: Path,
) -> None:
    """Counterexample: refetch completed but DQC rule still fails -> issue stays open."""
    issue = DQCIssue(
        issue_id="DQC-20250102-cn_stock_bars_daily-R_COMPLETENESS-abcd",
        run_id="run-1",
        created_at="2025-01-02T00:00:00+00:00",
        asset_type="cn_stock_bars_daily",
        trade_date="2025-01-02",
        source="tushare",
        secondary_source=None,
        category="completeness",
        severity="error",
        rule_id="R_COMPLETENESS",
        rule_name="R_COMPLETENESS",
        description="missing rows",
        status="open",
    )
    save_issues([issue], data_root=tmp_path)

    failed_eval = _make_batch(
        [
            _make_check(
                rule_id="R_COMPLETENESS",
                severity="HARD",
                action_taken="reject_batch",
                failing_count=5,
            )
        ],
        batch_status="rejected",
        reject_reason="R_COMPLETENESS",
    )
    res_fail = evaluate_and_persist_recheck(
        tmp_path,
        issue,
        failed_eval,
        recheck_trade_date="2025-01-02",
        recheck_asset_type="cn_stock_bars_daily",
        retry_completed=True,
    )
    assert res_fail["can_close"] is False
    loaded = load_issues(data_root=tmp_path, merge_updates=True)
    assert loaded[0].status == "open"

    passed_eval = _make_batch(
        [
            _make_check(
                rule_id="R_COMPLETENESS",
                severity="HARD",
                action_taken="pass",
                failing_count=0,
            )
        ],
        batch_status="accepted",
    )
    res_ok = evaluate_and_persist_recheck(
        tmp_path,
        issue,
        passed_eval,
        recheck_trade_date="2025-01-02",
        recheck_asset_type="cn_stock_bars_daily",
        retry_completed=True,
    )
    assert res_ok["can_close"] is True
    assert res_ok["recommended_status"] == "auto_resolved"
    # Single-writer contract: Platform writes recheck_evidence.jsonl, never issue_updates.jsonl
    assert not (tmp_path / "dqc" / "issue_updates.jsonl").exists()
    assert (tmp_path / "dqc" / "recheck_evidence.jsonl").is_file()


def test_v06_five_dqc_issue_scenarios_and_source_version(tmp_path: Path) -> None:
    """Verify batch_reject, partial_drop, cross_source, warning, coverage_gap samples."""
    scenarios = [
        ("batch_reject", "HARD", "reject_batch", 20, "rejected", "R_BATCH_REJECT"),
        ("partial_drop", "HARD", "drop", 12, "accepted", "R_PARTIAL_DROP"),
        ("soft_warning", "SOFT", "flag", 5, "accepted_with_warnings", "R_SOFT_WARN"),
        ("coverage_gap", "HARD", "reject_batch", 10, "rejected", "R_COVERAGE_GAP"),
    ]
    for scenario, sev, action, fail_cnt, b_status, rule_id in scenarios:
        ev = _make_batch(
            [
                _make_check(
                    rule_id=rule_id,
                    severity=sev,
                    action_taken=action,
                    failing_count=fail_cnt,
                )
            ],
            batch_status=b_status,
            reject_reason=rule_id if b_status == "rejected" else None,
        )
        issues = generate_issues(
            ev,
            asset_type="cn_stock_bars_daily",
            trade_date="2025-01-02",
            source="tushare",
            run_id=f"run-{scenario}",
            total_rows=100,
        )
        assert len(issues) >= 1
        assert issues[0].source == "tushare"
        save_issues(issues, data_root=tmp_path)

    cc = CrossCheckResult(
        table="cn_stock_bars_daily",
        trade_date="2025-01-02",
        primary_source="tushare",
        secondary_source="qdc",
        total_rows=100,
        matched_rows=100,
        mismatched_fields={
            "close": MismatchDetail(
                field="close",
                mismatch_count=3,
                mismatch_rate=0.03,
                max_abs_diff=0.15,
                sample_tickers=["000001.SZ"],
            )
        },
        missing_in_primary=0,
        missing_in_secondary=0,
    )
    cc_issues = generate_cross_check_issues(cc, run_id="run-cc")
    assert len(cc_issues) >= 1
    save_issues(cc_issues, data_root=tmp_path)
    all_loaded = load_issues(data_root=tmp_path)
    assert len(all_loaded) >= 5


def test_v06_duckdb_overlapping_lock_cross_process_and_recovery(tmp_path: Path) -> None:
    """Verify real DuckDB write lock blocks overlapping connections and recovers on close."""
    bars_dir = tmp_path / "asset" / "cn_stock_bars_daily"
    bars_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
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
    ).to_parquet(bars_dir / "2025-01-02.parquet", index=False)

    writer = DataAPI(data_root=tmp_path, read_only=False)
    try:
        writer.register_views()
        code = (
            "import duckdb; "
            f"duckdb.connect({str(tmp_path / 'catalog.duckdb')!r}, read_only=False)"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert proc.returncode != 0
        assert "lock" in (proc.stderr + proc.stdout).lower()
    finally:
        writer.close()

    ro = DataAPI(data_root=tmp_path, read_only=True)
    try:
        df = ro.query("SELECT ticker, close FROM asset.cn_stock_bars_daily")
        assert len(df) == 1
        assert df["close"].iloc[0] == pytest.approx(10.2)
    finally:
        ro.close()
