"""Unit tests for data.dqc.issue and fetch_daily --asset-type CLI."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from data.dqc import engine
from data.dqc.issue import (
    DQCIssue,
    _is_known_exemption,
    generate_cross_check_issues,
    generate_issues,
    issue_updates_path,
    issues_path,
    load_issues,
    make_issue_id,
    save_issues,
)
from data.dqc.severity import DQCBatchReject
from data.ingestion import CrossCheckResult, IngestOutcome, MismatchDetail
from scripts.ingestion import fetch_daily


def _make_check_result(
    rule_id: str = "L01",
    rule_name: str = "price_positive",
    *,
    severity: str = "HARD",
    action_taken: str = "drop",
    total_rows: int = 1000,
    failing_count: int = 50,
    sample_tickers: list[str] | None = None,
) -> engine.CheckResult:
    mask = pd.Series([True] * failing_count + [False] * (total_rows - failing_count))
    return engine.CheckResult(
        rule_id=rule_id,
        rule_name=rule_name,
        dimension="legality",
        severity=severity,
        action_taken=action_taken,
        total_rows=total_rows,
        failing_rows=mask,
        failing_rate=failing_count / total_rows if total_rows else 0.0,
        sample_tickers=sample_tickers or ["600519.SH", "000001.SZ"],
        sample_values=[-1.0],
    )


def test_make_issue_id_canonical_and_deterministic() -> None:
    id1 = make_issue_id("2026-11-17", "bars_daily", "L01")
    id2 = make_issue_id("2026-11-17", "cn_stock_bars_daily", "L01")
    id3 = make_issue_id(
        "2026-11-17", "cn_stock_bars_daily", "cross_check", extra_key="amount:qdc"
    )
    id4 = make_issue_id(
        "2026-11-17", "cn_stock_bars_daily", "cross_check", extra_key="volume:qdc"
    )

    assert id1 == id2
    assert id1.startswith("DQC-20261117-cn_stock_bars_daily-L01-")
    assert len(id1.rsplit("-", 1)[-1]) == 4
    assert id3 != id4


def test_save_and_load_issues_idempotent_and_merge_updates(tmp_path: Path) -> None:
    issue = DQCIssue(
        issue_id=make_issue_id("2026-11-17", "cn_stock_bars_daily", "L01"),
        run_id="run001",
        created_at="2026-11-17T16:10:00+08:00",
        asset_type="cn_stock_bars_daily",
        trade_date="2026-11-17",
        source="straightflush",
        secondary_source="qdc",
        category="data_repair",
        severity="CRITICAL",
        rule_id="L01",
        rule_name="price_positive",
        description="cn_stock_bars_daily 2026-11-17 L01 触发率5.00%",
        failing_rate=0.05,
        failing_count=50,
        total_rows=1000,
        sample_tickers=["600519.SH"],
        suggested_action="refetch",
        action_params={"asset_type": "cn_stock_bars_daily", "trade_date": "2026-11-17"},
    )

    out_path = save_issues([issue], data_root=tmp_path)
    assert out_path == issues_path(tmp_path)
    # 重复写入同一 issue_id 应幂等去重
    save_issues([issue], data_root=tmp_path)

    lines = out_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    assert "触发率5.00%" in lines[0]

    # 写入 issue_updates.jsonl 模拟 Harness 状态回写
    upd_path = issue_updates_path(tmp_path)
    upd_path.write_text(
        json.dumps(
            {
                "issue_id": issue.issue_id,
                "status": "auto_resolved",
                "resolved_at": "2026-11-17T16:20:00+08:00",
                "resolution": "refetch_success",
            },
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )

    loaded = load_issues(tmp_path)
    assert len(loaded) == 1
    assert loaded[0].status == "auto_resolved"
    assert loaded[0].resolution == "refetch_success"
    assert load_issues(tmp_path, status="open") == []


def test_is_known_exemption_matches_source_priority_config() -> None:
    assert _is_known_exemption(
        "cn_stock_fundamental",
        "float_market_cap",
        ["600519.SH"],
        trade_date="2026-11-17",
    )
    assert _is_known_exemption(
        "cn_stock_bars_minute",
        "volume",
        ["688001.SH", "688002.SH"],
        trade_date="2026-01-15",
    )
    assert not _is_known_exemption(
        "cn_stock_bars_daily", "close", ["600519.SH"], trade_date="2026-11-17"
    )


def test_generate_issues_maps_reject_drop_and_escalated_alarm() -> None:
    hard_res = _make_check_result(
        "L01", "price_positive", total_rows=1000, failing_count=50
    )
    rejected_eval = engine.BatchEvaluation(
        hard_results=[hard_res],
        soft_results=[],
        rows_to_drop=hard_res.failing_rows,
        quality_flag=pd.Series(0, index=range(1000), dtype="int64"),
        warnings=[],
        batch_status="rejected",
        reject_reason="rule_escalation:L01",
        flagged_count=0,
    )
    rej_issues = generate_issues(
        rejected_eval,
        asset_type="bars_daily",
        trade_date=date(2026, 11, 17),
        source="straightflush",
        run_id="r1",
        total_rows=1000,
    )
    assert len(rej_issues) == 1
    assert rej_issues[0].asset_type == "cn_stock_bars_daily"
    assert rej_issues[0].category == "data_repair"
    assert rej_issues[0].severity == "CRITICAL"
    assert rej_issues[0].suggested_action == "refetch"
    assert rej_issues[0].action_params["retry_source"] == "straightflush"
    assert "suggested_action=refetch" in rej_issues[0].description

    # 行级 HARD drop > 1% + SOFT escalated_alarm
    drop_res = _make_check_result(
        "K02",
        "volume_amount_match",
        total_rows=1000,
        failing_count=20,
        sample_tickers=["920201.BJ"],
    )
    soft_res = _make_check_result(
        "K06",
        "daily_vs_minute",
        severity="SOFT",
        action_taken="flag",
        total_rows=1000,
        failing_count=150,
    )
    warn_eval = engine.BatchEvaluation(
        hard_results=[drop_res],
        soft_results=[soft_res],
        rows_to_drop=drop_res.failing_rows,
        quality_flag=pd.Series(0, index=range(1000), dtype="int64"),
        warnings=["escalated_alarm:K06"],
        batch_status="accepted_with_warnings",
        reject_reason=None,
        flagged_count=150,
    )
    acc_issues = generate_issues(
        warn_eval,
        asset_type="cn_stock_bars_minute",
        trade_date="2026-11-20",
        source="qdc",
        run_id="r2",
        total_rows=1000,
    )
    assert len(acc_issues) == 2
    assert acc_issues[0].category == "quality_tracking"
    assert acc_issues[0].severity == "HIGH"
    assert acc_issues[0].suggested_action == "investigate"
    assert "920201.BJ" in acc_issues[0].description

    assert acc_issues[1].category == "quality_tracking"
    assert acc_issues[1].severity == "MEDIUM"
    assert acc_issues[1].suggested_action == "monitor"
    assert acc_issues[1].rule_id == "K06"


def test_generate_cross_check_issues_respects_exemptions_and_coverage() -> None:
    cc = CrossCheckResult(
        table="cn_stock_index_bars_daily",
        trade_date="2026-11-17",
        primary_source="straightflush",
        secondary_source="qdc",
        total_rows=500,
        matched_rows=350,
        mismatched_fields={
            "volume": MismatchDetail(
                field="volume",
                mismatch_count=10,
                mismatch_rate=10 / 350,
                max_abs_diff=1000.0,
                sample_tickers=["399001.SZ"],  # 命中 source_priority.yaml 豁免
            ),
            "amount": MismatchDetail(
                field="amount",
                mismatch_count=20,
                mismatch_rate=20 / 350,
                max_abs_diff=12500.5,
                sample_tickers=["000300.SH"],
            ),
        },
        missing_in_primary=0,
        missing_in_secondary=150,
    )
    issues = generate_cross_check_issues(cc, run_id="cc1")
    assert len(issues) == 2

    caliber = issues[0]
    assert caliber.category == "caliber_review"
    assert caliber.suggested_action == "investigate"
    assert caliber.action_params == {
        "field": "amount",
        "primary": "straightflush",
        "secondary": "qdc",
        "max_abs_diff": 12500.5,
        "rule_id": "cross_check",
        "sample_tickers": ["000300.SH"],
    }

    cov = issues[1]
    assert cov.category == "coverage_alert"
    assert cov.suggested_action == "monitor"
    assert cov.failing_count == 150


def test_ingest_with_dqc_emits_issues_except_debug(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    df = pd.DataFrame(
        {
            "ticker": ["600519.SH", "000001.SZ"],
            "trade_date": ["2024-01-03", "2024-01-03"],
            "open": [-1.0, 10.0],
            "high": [11.0, 11.0],
            "low": [9.0, 9.0],
            "close": [10.0, 10.0],
            "volume": [100.0, 100.0],
            "amount": [1000.0, 1000.0],
            "adjfactor": [1.0, 1.0],
        }
    )
    bad_res = _make_check_result("L01", "price_positive", total_rows=2, failing_count=1)
    monkeypatch.setattr(
        engine,
        "run_all_checks",
        lambda *a, **kw: ([bad_res], []),
    )

    with pytest.raises(DQCBatchReject):
        engine.ingest_with_dqc(
            df,
            date(2024, 1, 3),
            "bars_daily",
            table="cn_stock_bars_daily",
            data_root=tmp_path,
            source_tag="qdc",
            run_type="debug",
        )
    assert not issues_path(tmp_path).exists()

    with pytest.raises(DQCBatchReject):
        engine.ingest_with_dqc(
            df,
            date(2024, 1, 3),
            "bars_daily",
            table="cn_stock_bars_daily",
            data_root=tmp_path,
            source_tag="qdc",
            run_type="daily",
        )
    loaded = load_issues(tmp_path)
    assert len(loaded) == 1
    assert loaded[0].suggested_action == "refetch"


def test_fetch_daily_asset_type_cli_and_exit_codes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    captured: dict[str, object] = {}

    def _fake_run_ingestion(tables, dates, **kwargs):
        captured["tables"] = tables
        captured["dates"] = dates
        captured["kwargs"] = kwargs
        return [
            IngestOutcome(
                table=tables[0],
                trade_date=dates[0],
                source=kwargs.get("source"),
                status="success",
                row_count=10,
            )
        ]

    monkeypatch.setattr(fetch_daily, "run_ingestion", _fake_run_ingestion)
    rc = fetch_daily.main(
        [
            "--asset-type",
            "bars_daily",
            "--date",
            "2026-11-17",
            "--source",
            "qdc",
            "--force",
            "--data-root",
            str(tmp_path),
        ]
    )
    assert rc == 0
    assert captured["tables"] == ["cn_stock_bars_daily"]
    assert captured["dates"] == [date(2026, 11, 17)]
    assert captured["kwargs"]["source"] == "qdc"
    assert captured["kwargs"]["force"] is True

    monkeypatch.setattr(
        fetch_daily,
        "run_ingestion",
        lambda tables, dates, **kwargs: [
            IngestOutcome(
                table=tables[0],
                trade_date=dates[0],
                source=kwargs.get("source"),
                status="failed",
                error="DQCBatchReject",
            )
        ],
    )
    rc_fail = fetch_daily.main(
        [
            "--asset-type",
            "cn_stock_bars_daily",
            "--date",
            "2026-11-17",
            "--source",
            "straightflush",
            "--force",
            "--data-root",
            str(tmp_path),
        ]
    )
    assert rc_fail == 1
