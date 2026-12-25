"""V05 counterexamples and cross-repo interface tests with real Quant_Harness DQCIssueUpdate."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import pytest

from data.dqc.issue import (
    DQCIssue,
    load_issues,
    merge_by_issue_id_and_revision,
    save_issues,
)

_HARNESS_CONTRACT = Path("/Users/nachuan/Documents/Quant_Harness/dqc/contract.py")


def _load_harness_contract():
    spec = importlib.util.spec_from_file_location(
        "harness_dqc_contract", _HARNESS_CONTRACT
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["harness_dqc_contract"] = mod
    spec.loader.exec_module(mod)
    return mod


def _base_issue(issue_id: str = "DQC-20250102-cn_stock_bars_daily-R1-abcd") -> DQCIssue:
    return DQCIssue(
        issue_id=issue_id,
        run_id="run-1",
        created_at="2025-01-02T00:00:00+00:00",
        asset_type="cn_stock_bars_daily",
        trade_date="2025-01-02",
        source="tushare",
        secondary_source=None,
        category="completeness",
        severity="error",
        rule_id="R1",
        rule_name="R1",
        description="desc",
        status="open",
    )


@pytest.mark.skipif(not _HARNESS_CONTRACT.is_file(), reason="Quant_Harness not present")
def test_v05_real_harness_append_issue_update_null_revision_loads_cleanly(
    tmp_path: Path,
) -> None:
    """Counterexample: real Harness DQCIssueUpdate(revision=None, seq=None) crashed load_issues."""
    hc = _load_harness_contract()
    issue = _base_issue()
    save_issues([issue], data_root=tmp_path)

    upd = hc.DQCIssueUpdate(
        issue_id=issue.issue_id,
        status="auto_resolved",
        updated_at="2025-01-02T12:00:00+00:00",
        resolution="refetched",
        revision=None,
        seq=None,
        reopen=False,
    )
    hc.append_issue_update(tmp_path, upd)

    loaded = load_issues(data_root=tmp_path, merge_updates=True)
    assert len(loaded) == 1
    assert loaded[0].status == "auto_resolved"
    assert loaded[0].resolution == "refetched"


def test_v05_layered_revision_seq_updated_at_and_terminal_reopen() -> None:
    """Verify revision -> seq -> updated_at hierarchy, nulls, equal versions, and reopen."""
    issue = _base_issue()
    updates = [
        # rev=1, seq=2, resolved
        {
            "issue_id": issue.issue_id,
            "revision": 1,
            "seq": 2,
            "status": "resolved",
            "updated_at": "2025-01-02T10:00:00+00:00",
        },
        # Equal rev=1, lower seq=1 -> must NOT overwrite
        {
            "issue_id": issue.issue_id,
            "revision": 1,
            "seq": 1,
            "status": "open",
            "reopen": True,
            "updated_at": "2025-01-02T11:00:00+00:00",
        },
        # Null revision/seq -> lower than non-null revision=1 -> must NOT overwrite
        {
            "issue_id": issue.issue_id,
            "revision": None,
            "seq": None,
            "status": "open",
            "reopen": True,
            "updated_at": "2025-01-02T12:00:00+00:00",
        },
    ]
    merged = merge_by_issue_id_and_revision([issue], updates)
    assert merged[0].status == "resolved"

    # Explicit reopen=True with newer revision=2 DOES reopen terminal issue
    updates.append(
        {
            "issue_id": issue.issue_id,
            "revision": 2,
            "seq": 1,
            "status": "open",
            "reopen": True,
            "updated_at": "2025-01-02T13:00:00+00:00",
        }
    )
    reopened = merge_by_issue_id_and_revision([issue], updates)
    assert reopened[0].status == "open"
