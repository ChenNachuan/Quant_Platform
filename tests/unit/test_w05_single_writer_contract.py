"""W05 counterexamples: Platform must NOT write Harness-exclusive issue_updates.jsonl."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sys

import pandas as pd
import pytest

from data.dqc.engine import BatchEvaluation, CheckResult
from data.dqc.issue import (
    DQCIssue,
    evaluate_and_persist_recheck,
    issue_updates_path,
    load_issues,
    merge_by_issue_id_and_revision,
    save_issues,
)

_HARNESS_CONTRACT = Path("/Users/nachuan/Documents/Quant_Harness/dqc/contract.py")


def _load_harness():
    spec = importlib.util.spec_from_file_location("harness_dqc_w05", _HARNESS_CONTRACT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["harness_dqc_w05"] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_passed_eval(rule_id: str) -> BatchEvaluation:
    return BatchEvaluation(
        hard_results=[
            CheckResult(
                rule_id=rule_id,
                rule_name=rule_id,
                dimension="completeness",
                severity="HARD",
                action_taken="pass",
                total_rows=100,
                failing_rows=pd.Series([False] * 100),
                failing_rate=0.0,
                sample_tickers=[],
                sample_values=[],
            )
        ],
        soft_results=[],
        rows_to_drop=pd.Series([False] * 100),
        quality_flag=pd.Series([0] * 100, dtype="int64"),
        warnings=[],
        batch_status="accepted",
        reject_reason=None,
        flagged_count=0,
    )


def _sample_issue() -> DQCIssue:
    return DQCIssue(
        issue_id="DQC-20250102-cn_stock_bars_daily-R_COMPLETENESS-w051",
        run_id="run-1",
        created_at="2025-01-02T00:00:00+00:00",
        asset_type="cn_stock_bars_daily",
        trade_date="2025-01-02",
        source="tushare",
        secondary_source=None,
        category="data_repair",
        severity="CRITICAL",
        rule_id="R_COMPLETENESS",
        rule_name="R_COMPLETENESS",
        description="missing rows",
        suggested_action="refetch",
        action_params={
            "asset_type": "cn_stock_bars_daily",
            "trade_date": "2025-01-02",
            "retry_source": "qdc",
        },
        status="open",
    )


@pytest.mark.skipif(not _HARNESS_CONTRACT.is_file(), reason="Quant_Harness not present")
def test_w05_platform_recheck_does_not_write_issue_updates_and_matches_harness(
    tmp_path: Path,
) -> None:
    """Counterexample: Platform must write recheck_evidence.jsonl, NOT issue_updates.jsonl."""
    hc = _load_harness()
    issue = _sample_issue()
    save_issues([issue], data_root=tmp_path)

    ev = _make_passed_eval(issue.rule_id)
    verdict = evaluate_and_persist_recheck(
        tmp_path,
        issue,
        ev,
        recheck_trade_date="2025-01-02",
        recheck_asset_type="cn_stock_bars_daily",
        retry_completed=True,
    )
    assert verdict["can_close"] is True
    assert verdict["recommended_status"] == "auto_resolved"
    # Single-writer rule: Platform MUST NOT create or append to issue_updates.jsonl
    assert not issue_updates_path(tmp_path).exists()

    evidence_path = tmp_path / "dqc" / "recheck_evidence.jsonl"
    assert evidence_path.is_file()
    ev_row = json.loads(
        evidence_path.read_text(encoding="utf-8").strip().splitlines()[-1]
    )
    assert ev_row["issue_id"] == issue.issue_id
    assert ev_row["recommended_status"] == "auto_resolved"

    # Harness writer performs the legitimate close
    upd = hc.DQCIssueUpdate(
        issue_id=issue.issue_id,
        status=ev_row["recommended_status"],
        updated_at=ev_row["checked_at"],
        resolution="recheck_passed",
        revision=None,
        seq=None,
        reopen=False,
    )
    hc.append_issue_update(tmp_path, upd)
    loaded = load_issues(data_root=tmp_path, merge_updates=True)
    assert loaded[0].status == "auto_resolved"
    eff_issues, eff_warnings = hc.load_effective_issues(tmp_path)
    assert eff_warnings == [], f"unexpected Harness warnings: {eff_warnings}"
    assert eff_issues[0].status == "auto_resolved"


def test_w05_unapproved_exemption_stays_open() -> None:
    """Unapproved exempted update (missing approver/scope/valid expires_at) must stay open."""
    issue = _sample_issue()
    merged = merge_by_issue_id_and_revision(
        [issue],
        [
            {
                "issue_id": issue.issue_id,
                "status": "exempted",
                "updated_at": "2025-01-02T12:00:00+00:00",
                "action_params": {},
            }
        ],
    )
    assert merged[0].status == "open"
