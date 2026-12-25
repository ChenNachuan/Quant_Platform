"""DQC 结构化工单（DQCIssue）定义、生成引擎与 JSONL 持久化。

实现 Quant-Platform 与 Quant-Harness 之间的数据质量工单契约：
- :class:`DQCIssue`：对齐共享契约的 22 个字段，``issue_id`` 采用
  ``DQC-{YYYYMMDD}-{table}-{rule_id}-{hash4}`` 确定性格式；
- :func:`save_issues`：在 ``FileLock`` 保护下按 ``issue_id`` 去重并追加写入
  ``{data_root}/dqc/issues.jsonl``（幂等）；
- :func:`load_issues`：读取 ``issues.jsonl`` 并可选合并 ``issue_updates.jsonl`` 最新状态；
- :func:`generate_issues` / :func:`generate_cross_check_issues`：将 DQC 评估结果与
  跨源比对结果映射为具备明确目标与完成定义的工单。
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Sequence

from core.config import DATA_ROOT
from data.storage_ops import FileLock
from data.storage_schema import resolve_table_name

if TYPE_CHECKING:  # pragma: no cover
    from data.dqc.engine import BatchEvaluation, CheckResult
    from data.ingestion import CrossCheckResult

__all__ = [
    "ISSUES_FILENAME",
    "ISSUE_UPDATES_FILENAME",
    "DQCIssue",
    "issues_path",
    "issue_updates_path",
    "make_issue_id",
    "save_issues",
    "load_issues",
    "generate_issues",
    "generate_cross_check_issues",
]

ISSUES_FILENAME = "issues.jsonl"
ISSUE_UPDATES_FILENAME = "issue_updates.jsonl"

_SAMPLE_LIMIT = 5
_CROSS_CHECK_ERROR_RATE = 0.01
_ROW_DROP_INVESTIGATE_RATE = 0.01
_COVERAGE_ALERT_MIN_MISSING = 100


def _now_iso() -> str:
    """返回带本地时区的 ISO-8601 时间戳。"""
    return datetime.now().astimezone().isoformat(timespec="seconds")


def _date_str(value: str | date) -> str:
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    return str(value)[:10]


def issues_path(data_root: str | os.PathLike[str] = str(DATA_ROOT)) -> Path:
    """返回工单主表 ``{data_root}/dqc/issues.jsonl`` 路径。"""
    return Path(data_root) / "dqc" / ISSUES_FILENAME


def issue_updates_path(data_root: str | os.PathLike[str] = str(DATA_ROOT)) -> Path:
    """返回工单状态回写表 ``{data_root}/dqc/issue_updates.jsonl`` 路径。"""
    return Path(data_root) / "dqc" / ISSUE_UPDATES_FILENAME


def make_issue_id(
    trade_date: str | date,
    asset_type: str,
    rule_id: str,
    *,
    extra_key: str = "",
) -> str:
    """生成确定性全局唯一工单 ID：``DQC-{YYYYMMDD}-{table}-{rule_id}-{hash4}``。

    同一交易日、同一规范表、同一规则（及跨源场景下的同一字段）生成相同 ID，
    以配合 :func:`save_issues` 实现幂等去重。
    """
    canonical = resolve_table_name(asset_type)
    ds = _date_str(trade_date)
    ymd = ds.replace("-", "")
    digest_src = f"{ds}|{canonical}|{rule_id}|{extra_key}".encode("utf-8")
    hash4 = hashlib.sha1(digest_src).hexdigest()[:4]
    return f"DQC-{ymd}-{canonical}-{rule_id}-{hash4}"


@dataclass
class DQCIssue:
    """Quant-Platform 与 Quant-Harness 共享的 DQC 工单数据结构。"""

    issue_id: str
    run_id: str
    created_at: str
    asset_type: str
    trade_date: str
    source: str
    secondary_source: str | None
    category: str
    severity: str
    rule_id: str
    rule_name: str
    description: str
    failing_rate: float = 0.0
    failing_count: int = 0
    total_rows: int = 0
    sample_tickers: list[str] = field(default_factory=list)
    max_abs_diff: float | None = None
    suggested_action: str = "investigate"
    action_params: dict[str, Any] = field(default_factory=dict)
    status: str = "open"
    resolved_at: str | None = None
    resolution: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """序列化为符合 JSONL 契约的字典。"""
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DQCIssue:
        """从 JSON 对象反序列化为 :class:`DQCIssue`。"""
        return cls(
            issue_id=str(payload["issue_id"]),
            run_id=str(payload.get("run_id", "")),
            created_at=str(payload.get("created_at", "")),
            asset_type=str(payload["asset_type"]),
            trade_date=str(payload["trade_date"]),
            source=str(payload.get("source", "")),
            secondary_source=payload.get("secondary_source"),
            category=str(payload["category"]),
            severity=str(payload["severity"]),
            rule_id=str(payload["rule_id"]),
            rule_name=str(payload.get("rule_name", "")),
            description=str(payload.get("description", "")),
            failing_rate=float(payload.get("failing_rate") or 0.0),
            failing_count=int(payload.get("failing_count") or 0),
            total_rows=int(payload.get("total_rows") or 0),
            sample_tickers=list(payload.get("sample_tickers") or []),
            max_abs_diff=(
                float(payload["max_abs_diff"])
                if payload.get("max_abs_diff") is not None
                else None
            ),
            suggested_action=str(payload.get("suggested_action", "investigate")),
            action_params=dict(payload.get("action_params") or {}),
            status=str(payload.get("status", "open")),
            resolved_at=payload.get("resolved_at"),
            resolution=payload.get("resolution"),
        )


def _business_key_from_dict(obj: dict[str, Any]) -> tuple[str, str, str, str]:
    params = obj.get("action_params") or {}
    extra = str(params.get("extra_key", "")) if isinstance(params, dict) else ""
    asset_raw = str(obj.get("asset_type", ""))
    try:
        canonical = resolve_table_name(asset_raw) if asset_raw else ""
    except KeyError:
        canonical = asset_raw
    return (
        _date_str(str(obj.get("trade_date", ""))) if obj.get("trade_date") else "",
        canonical,
        str(obj.get("rule_id", "")),
        extra,
    )


def _read_existing_issue_keys(path: Path) -> dict[str, tuple[str, str, str, str]]:
    if not path.is_file():
        return {}
    keys: dict[str, tuple[str, str, str, str]] = {}
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            raw = line.strip()
            if not raw:
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and "issue_id" in obj:
                keys[str(obj["issue_id"])] = _business_key_from_dict(obj)
    return keys


def save_issues(
    issues: Sequence[DQCIssue],
    data_root: str | os.PathLike[str] = str(DATA_ROOT),
) -> Path:
    """在文件锁保护下按 ``issue_id`` 去重并追加写入 ``dqc/issues.jsonl``（检测短哈希冲突）。"""
    target = issues_path(data_root)
    if not issues:
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(target):
        existing_keys = _read_existing_issue_keys(target)
        to_write: list[DQCIssue] = []
        for issue in issues:
            bkey = _business_key_from_dict(issue.to_dict())
            if issue.issue_id in existing_keys:
                if existing_keys[issue.issue_id] != bkey:
                    raise ValueError(
                        f"Issue ID short-hash conflict for {issue.issue_id!r}: "
                        f"existing={existing_keys[issue.issue_id]} vs incoming={bkey}"
                    )
                continue
            existing_keys[issue.issue_id] = bkey
            to_write.append(issue)
        if to_write:
            with target.open("a", encoding="utf-8") as fh:
                for issue in to_write:
                    fh.write(json.dumps(issue.to_dict(), ensure_ascii=False) + "\n")
    return target


_TERMINAL_STATUSES = frozenset(
    {"resolved", "auto_resolved", "manually_resolved", "wontfix", "exempted", "closed"}
)


def _opt_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _parse_utc_ts(val: Any) -> datetime | None:
    if not val:
        return None
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            from datetime import timezone

            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except (TypeError, ValueError):
        return None


def _update_is_newer(candidate: dict[str, Any], current: dict[str, Any]) -> bool | None:
    """Compare updates by revision -> seq -> updated_at (Harness-compatible)."""
    for field_name in ("revision", "seq"):
        a = _opt_int(candidate.get(field_name))
        b = _opt_int(current.get(field_name))
        if a is not None and b is not None:
            if a != b:
                return a > b
            continue
        if a is not None and b is None:
            return True
        if a is None and b is not None:
            return False

    ts_a = _parse_utc_ts(candidate.get("updated_at"))
    ts_b = _parse_utc_ts(current.get("updated_at"))
    if ts_a is not None and ts_b is not None:
        if ts_a != ts_b:
            return ts_a > ts_b
        return False
    return None


def _exemption_approved(upd: dict[str, Any]) -> bool:
    detail = upd.get("detail")
    params = (
        upd.get("action_params")
        or (detail.get("action_params") if isinstance(detail, dict) else None)
        or {}
    )
    if not isinstance(params, dict):
        return False
    expires = params.get("expires_at")
    try:
        valid_date = date.fromisoformat(str(expires)) >= date.today()
    except (TypeError, ValueError):
        valid_date = False
    return bool(params.get("approver") and params.get("scope") and valid_date)


def _apply_updates_by_revision(
    by_id: dict[str, dict[str, Any]],
    updates: Sequence[dict[str, Any]],
) -> None:
    latest_upd: dict[str, dict[str, Any]] = {}
    for upd in updates:
        if not isinstance(upd, dict) or "issue_id" not in upd:
            continue
        iid = str(upd["issue_id"])
        if iid not in by_id:
            continue
        prev = latest_upd.get(iid)
        cur_status = str((prev or by_id[iid]).get("status", "open"))
        cand_status = str(upd.get("status", cur_status))
        if prev is not None:
            newer = _update_is_newer(upd, prev)
            if newer is False:
                continue
            if cur_status in _TERMINAL_STATUSES and cand_status == "open":
                if not bool(upd.get("reopen", False)) or newer is not True:
                    continue
        elif cur_status in _TERMINAL_STATUSES and cand_status == "open":
            if not bool(upd.get("reopen", False)):
                continue

        if cand_status == "exempted" and not _exemption_approved(upd):
            cand_status = "open"
            upd = dict(upd)
            upd["status"] = "open"

        latest_upd[iid] = upd
        for key in (
            "status",
            "resolved_at",
            "resolution",
            "suggested_action",
            "action_params",
        ):
            if key in upd:
                by_id[iid][key] = upd[key]


def merge_by_issue_id_and_revision(
    issues: Sequence[DQCIssue],
    updates: Sequence[dict[str, Any]],
) -> list[DQCIssue]:
    """按 ``issue_id`` 与单调 ``revision`` 合并更新，忽略乱序旧版本。"""
    by_id: dict[str, dict[str, Any]] = {
        issue.issue_id: issue.to_dict() for issue in issues
    }
    _apply_updates_by_revision(by_id, updates)
    return [DQCIssue.from_dict(payload) for payload in by_id.values()]


def recheck_exact_asset_date_rule(
    issue: DQCIssue,
    *,
    recheck_trade_date: str | date,
    recheck_asset_type: str,
    recheck_rule_id: str,
    retry_completed: bool,
    recheck_passed: bool,
) -> dict[str, Any]:
    """仅当重拉完成且精确匹配 ``(trade_date, table, rule_id)`` 复检通过时才允许结案。"""
    if not retry_completed:
        return {
            "can_close": False,
            "status": issue.status,
            "reason": "retry_incomplete",
        }
    try:
        issue_table = resolve_table_name(issue.asset_type)
    except KeyError:
        issue_table = issue.asset_type
    try:
        rec_table = resolve_table_name(recheck_asset_type)
    except KeyError:
        rec_table = recheck_asset_type
    if (
        _date_str(recheck_trade_date) != _date_str(issue.trade_date)
        or rec_table != issue_table
        or str(recheck_rule_id) != str(issue.rule_id)
    ):
        return {"can_close": False, "status": issue.status, "reason": "scope_mismatch"}
    if not recheck_passed:
        return {
            "can_close": False,
            "status": issue.status,
            "recommended_status": issue.status,
            "reason": "recheck_failed",
        }
    return {
        "can_close": True,
        "status": "resolved",
        "recommended_status": "auto_resolved",
        "reason": "recheck_passed",
    }


def evaluate_and_persist_recheck(
    data_root: str | os.PathLike[str],
    issue: DQCIssue,
    eval_result: BatchEvaluation,
    *,
    recheck_trade_date: str | date,
    recheck_asset_type: str,
    retry_completed: bool = True,
    updated_at: str | None = None,
) -> dict[str, Any]:
    """Run exact recheck and append Platform-owned evidence (never writes issue_updates.jsonl)."""
    all_results = list(eval_result.hard_results) + list(eval_result.soft_results)
    matched = [r for r in all_results if r.rule_id == issue.rule_id]
    recheck_passed = bool(
        matched
        and all(r.action_taken == "pass" and r.failing_count == 0 for r in matched)
    )
    verdict = recheck_exact_asset_date_rule(
        issue,
        recheck_trade_date=recheck_trade_date,
        recheck_asset_type=recheck_asset_type,
        recheck_rule_id=issue.rule_id,
        retry_completed=retry_completed,
        recheck_passed=recheck_passed,
    )
    evidence_file = Path(data_root) / "dqc" / "recheck_evidence.jsonl"
    evidence_file.parent.mkdir(parents=True, exist_ok=True)
    ts = updated_at or _now_iso()
    evidence = {
        "issue_id": issue.issue_id,
        "trade_date": _date_str(recheck_trade_date),
        "asset_type": str(recheck_asset_type),
        "rule_id": str(issue.rule_id),
        "retry_completed": bool(retry_completed),
        "recheck_passed": bool(recheck_passed),
        "can_close": bool(verdict["can_close"]),
        "recommended_status": str(verdict.get("recommended_status", issue.status)),
        "reason": str(verdict["reason"]),
        "checked_at": ts,
    }
    with FileLock(evidence_file):
        with evidence_file.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(evidence, ensure_ascii=False) + "\n")
    verdict["evidence_path"] = str(evidence_file)
    verdict["checked_at"] = ts
    return verdict


def load_issues(
    data_root: str | os.PathLike[str] = str(DATA_ROOT),
    *,
    status: str | None = None,
    merge_updates: bool = True,
) -> list[DQCIssue]:
    """读取 ``dqc/issues.jsonl``（按 ``issue_id`` 去重）并可选合并 ``issue_updates.jsonl``。"""
    target = issues_path(data_root)
    if not target.is_file():
        return []
    by_id: dict[str, dict[str, Any]] = {}
    with target.open("r", encoding="utf-8") as fh:
        for line in fh:
            raw = line.strip()
            if not raw:
                continue
            obj = json.loads(raw)
            if isinstance(obj, dict) and "issue_id" in obj:
                by_id[str(obj["issue_id"])] = obj

    if merge_updates:
        updates_file = issue_updates_path(data_root)
        if updates_file.is_file():
            updates: list[dict[str, Any]] = []
            with updates_file.open("r", encoding="utf-8") as fh:
                for line in fh:
                    raw = line.strip()
                    if not raw:
                        continue
                    upd = json.loads(raw)
                    if isinstance(upd, dict):
                        updates.append(upd)
            _apply_updates_by_revision(by_id, updates)

    result = [DQCIssue.from_dict(payload) for payload in by_id.values()]
    if status is not None:
        result = [item for item in result if item.status == status]
    return result


def _is_known_exemption(
    asset_type: str,
    field_name: str,
    sample_tickers: Sequence[str],
    *,
    trade_date: str | date | None = None,
) -> bool:
    """检查 ``(asset_type, field_name, sample_tickers)`` 是否命中已知口径豁免配置。"""
    import pandas as pd

    from data.ingestion import _is_exempt, load_exemptions

    canonical = resolve_table_name(asset_type)
    exemptions = load_exemptions(canonical, trade_date=trade_date)
    if not exemptions:
        return False
    # 若配置了全标的通配 "*" 且覆盖该字段（或 "*"），直接豁免
    wildcard_fields = exemptions.get("*")
    if wildcard_fields and (field_name in wildcard_fields or "*" in wildcard_fields):
        return True
    if not sample_tickers:
        return False
    tickers_series = pd.Series([str(t) for t in sample_tickers], dtype=str)
    return bool(_is_exempt(tickers_series, field_name, exemptions).all())


def _resolve_fallback_source(asset_type: str, primary_source: str) -> str | None:
    from data.ingestion import get_source_priority

    try:
        priority = get_source_priority(resolve_table_name(asset_type))
    except KeyError:
        return None
    for src in priority:
        if src != primary_source:
            return src
    return None


def _format_samples(sample_tickers: Sequence[str]) -> str:
    if not sample_tickers:
        return "无样本标的"
    shown = list(sample_tickers[:_SAMPLE_LIMIT])
    joined = ", ".join(shown)
    if len(sample_tickers) > _SAMPLE_LIMIT:
        return f"{joined} 等{len(sample_tickers)}只"
    return joined


def _build_dqc_description(
    canonical: str,
    trade_date_str: str,
    rule_id: str,
    rule_name: str,
    *,
    failing_rate: float,
    failing_count: int,
    total_rows: int,
    sample_tickers: Sequence[str],
    source: str,
    suggested_action: str,
    extra: str = "",
) -> str:
    samples = _format_samples(sample_tickers)
    detail = (
        f"{canonical} {trade_date_str} {rule_id} {rule_name} "
        f"触发率{failing_rate:.2%}，影响{failing_count}/{total_rows}行"
        f"（{samples}），source={source or 'unknown'}，"
        f"suggested_action={suggested_action}"
    )
    if extra:
        return f"{detail}；{extra}"
    return detail


def _pick_reject_rule(evaluation: BatchEvaluation) -> CheckResult | None:
    reason = evaluation.reject_reason or ""
    if reason.startswith("rule_escalation:"):
        target_id = reason.split(":", 1)[1]
        for res in evaluation.hard_results:
            if res.rule_id == target_id:
                return res
    failing = [r for r in evaluation.hard_results if r.failing_count > 0]
    if not failing:
        return None
    return max(failing, key=lambda r: (r.failing_rate, r.failing_count))


def generate_issues(
    evaluation: BatchEvaluation,
    *,
    asset_type: str,
    trade_date: str | date,
    source: str,
    run_id: str,
    total_rows: int,
    created_at: str | None = None,
) -> list[DQCIssue]:
    """将单批次 DQC 评估结论转换为标准化 :class:`DQCIssue` 列表。

    映射规则：
    1. ``batch_status == "rejected"`` -> ``data_repair / CRITICAL / refetch``；
    2. 未整批拒收且存在 ``action_taken == "drop"`` 且 ``failing_rate > 0.01``
       -> ``quality_tracking / HIGH / investigate``；
    5. ``warnings`` 中以 ``"escalated_alarm:"`` 开头的规则
       -> ``quality_tracking / MEDIUM / monitor``。
    """
    canonical = resolve_table_name(asset_type)
    ds = _date_str(trade_date)
    ts = created_at or _now_iso()
    issues: list[DQCIssue] = []

    if evaluation.batch_status == "rejected":
        trigger = _pick_reject_rule(evaluation)
        rule_id = trigger.rule_id if trigger is not None else "batch_reject"
        rule_name = trigger.rule_name if trigger is not None else "batch_reject"
        failing_count = (
            trigger.failing_count if trigger is not None else evaluation.rows_would_drop
        )
        failing_rate = (
            trigger.failing_rate
            if trigger is not None
            else (failing_count / total_rows if total_rows else 0.0)
        )
        samples = list(trigger.sample_tickers[:_SAMPLE_LIMIT]) if trigger else []
        fallback = _resolve_fallback_source(canonical, source)
        issues.append(
            DQCIssue(
                issue_id=make_issue_id(ds, canonical, rule_id),
                run_id=run_id,
                created_at=ts,
                asset_type=canonical,
                trade_date=ds,
                source=source,
                secondary_source=fallback,
                category="data_repair",
                severity="CRITICAL",
                rule_id=rule_id,
                rule_name=rule_name,
                description=_build_dqc_description(
                    canonical,
                    ds,
                    rule_id,
                    rule_name,
                    failing_rate=failing_rate,
                    failing_count=failing_count,
                    total_rows=total_rows,
                    sample_tickers=samples,
                    source=source,
                    suggested_action="refetch",
                    extra=f"reject_reason={evaluation.reject_reason or 'rejected'}",
                ),
                failing_rate=round(float(failing_rate), 6),
                failing_count=int(failing_count),
                total_rows=int(total_rows),
                sample_tickers=samples,
                max_abs_diff=None,
                suggested_action="refetch",
                action_params={
                    "asset_type": canonical,
                    "trade_date": ds,
                    "retry_source": source,
                    "fallback_source": fallback,
                },
            )
        )
        return issues

    # 规则 2：行级 HARD 规则触发但未整批拒收
    for res in evaluation.hard_results:
        if res.action_taken != "drop" or res.failing_rate <= _ROW_DROP_INVESTIGATE_RATE:
            continue
        samples = list(res.sample_tickers[:_SAMPLE_LIMIT])
        issues.append(
            DQCIssue(
                issue_id=make_issue_id(ds, canonical, res.rule_id),
                run_id=run_id,
                created_at=ts,
                asset_type=canonical,
                trade_date=ds,
                source=source,
                secondary_source=None,
                category="quality_tracking",
                severity="HIGH",
                rule_id=res.rule_id,
                rule_name=res.rule_name,
                description=_build_dqc_description(
                    canonical,
                    ds,
                    res.rule_id,
                    res.rule_name,
                    failing_rate=res.failing_rate,
                    failing_count=res.failing_count,
                    total_rows=res.total_rows or total_rows,
                    sample_tickers=samples,
                    source=source,
                    suggested_action="investigate",
                ),
                failing_rate=round(float(res.failing_rate), 6),
                failing_count=int(res.failing_count),
                total_rows=int(res.total_rows or total_rows),
                sample_tickers=samples,
                max_abs_diff=None,
                suggested_action="investigate",
                action_params={
                    "asset_type": canonical,
                    "trade_date": ds,
                    "rule_id": res.rule_id,
                    "source": source,
                    "sample_tickers": samples,
                },
            )
        )

    # 规则 5：SOFT 升级告警
    soft_by_id = {r.rule_id: r for r in evaluation.soft_results}
    for warn in evaluation.warnings:
        if not warn.startswith("escalated_alarm:"):
            continue
        rule_id = warn.split(":", 1)[1]
        res = soft_by_id.get(rule_id)
        if res is None:
            continue
        samples = list(res.sample_tickers[:_SAMPLE_LIMIT])
        issues.append(
            DQCIssue(
                issue_id=make_issue_id(ds, canonical, res.rule_id),
                run_id=run_id,
                created_at=ts,
                asset_type=canonical,
                trade_date=ds,
                source=source,
                secondary_source=None,
                category="quality_tracking",
                severity="MEDIUM",
                rule_id=res.rule_id,
                rule_name=res.rule_name,
                description=_build_dqc_description(
                    canonical,
                    ds,
                    res.rule_id,
                    res.rule_name,
                    failing_rate=res.failing_rate,
                    failing_count=res.failing_count,
                    total_rows=res.total_rows or total_rows,
                    sample_tickers=samples,
                    source=source,
                    suggested_action="monitor",
                ),
                failing_rate=round(float(res.failing_rate), 6),
                failing_count=int(res.failing_count),
                total_rows=int(res.total_rows or total_rows),
                sample_tickers=samples,
                max_abs_diff=None,
                suggested_action="monitor",
                action_params={
                    "asset_type": canonical,
                    "trade_date": ds,
                    "rule_id": res.rule_id,
                    "source": source,
                    "sample_tickers": samples,
                },
            )
        )

    return issues


def generate_cross_check_issues(
    result: CrossCheckResult,
    *,
    run_id: str = "",
    created_at: str | None = None,
) -> list[DQCIssue]:
    """将跨源比对结果转换为标准化 :class:`DQCIssue` 列表。

    映射规则：
    3. ``mismatch_rate > 0.01`` 且未命中豁免 -> ``caliber_review / MEDIUM / investigate``；
    4. ``missing_in_secondary > 100`` -> ``coverage_alert / MEDIUM / monitor``。
    """
    canonical = resolve_table_name(result.table)
    ds = _date_str(result.trade_date)
    ts = created_at or _now_iso()
    issues: list[DQCIssue] = []

    for field_name, detail in sorted(result.mismatched_fields.items()):
        if detail.mismatch_rate <= _CROSS_CHECK_ERROR_RATE:
            continue
        samples = list(detail.sample_tickers[:_SAMPLE_LIMIT])
        if _is_known_exemption(canonical, field_name, samples, trade_date=ds):
            continue
        issues.append(
            DQCIssue(
                issue_id=make_issue_id(
                    ds,
                    canonical,
                    "cross_check",
                    extra_key=f"{field_name}:{result.secondary_source}",
                ),
                run_id=run_id,
                created_at=ts,
                asset_type=canonical,
                trade_date=ds,
                source=result.primary_source,
                secondary_source=result.secondary_source,
                category="caliber_review",
                severity="MEDIUM",
                rule_id="cross_check",
                rule_name=f"cross_check_{field_name}",
                description=(
                    f"{canonical} {ds} cross_check {field_name} "
                    f"({result.primary_source} vs {result.secondary_source}) "
                    f"不一致率{detail.mismatch_rate:.2%}，"
                    f"影响{detail.mismatch_count}/{result.matched_rows}行"
                    f"（{_format_samples(samples)}），"
                    f"max_abs_diff={detail.max_abs_diff:.6f}，"
                    f"suggested_action=investigate"
                ),
                failing_rate=round(float(detail.mismatch_rate), 6),
                failing_count=int(detail.mismatch_count),
                total_rows=int(result.matched_rows),
                sample_tickers=samples,
                max_abs_diff=float(detail.max_abs_diff),
                suggested_action="investigate",
                action_params={
                    "field": field_name,
                    "primary": result.primary_source,
                    "secondary": result.secondary_source,
                    "max_abs_diff": float(detail.max_abs_diff),
                    "rule_id": "cross_check",
                    "sample_tickers": samples,
                },
            )
        )

    if result.missing_in_secondary > _COVERAGE_ALERT_MIN_MISSING:
        rate = (
            result.missing_in_secondary / result.total_rows
            if result.total_rows
            else 0.0
        )
        issues.append(
            DQCIssue(
                issue_id=make_issue_id(
                    ds,
                    canonical,
                    "cross_check_coverage",
                    extra_key=result.secondary_source,
                ),
                run_id=run_id,
                created_at=ts,
                asset_type=canonical,
                trade_date=ds,
                source=result.primary_source,
                secondary_source=result.secondary_source,
                category="coverage_alert",
                severity="MEDIUM",
                rule_id="cross_check_coverage",
                rule_name="missing_in_secondary",
                description=(
                    f"{canonical} {ds} cross_check_coverage "
                    f"({result.primary_source} vs {result.secondary_source}) "
                    f"备源缺失{result.missing_in_secondary}/{result.total_rows}行"
                    f"（缺失率{rate:.2%}），suggested_action=monitor"
                ),
                failing_rate=round(float(rate), 6),
                failing_count=int(result.missing_in_secondary),
                total_rows=int(result.total_rows),
                sample_tickers=[],
                max_abs_diff=None,
                suggested_action="monitor",
                action_params={
                    "asset_type": canonical,
                    "trade_date": ds,
                    "primary": result.primary_source,
                    "secondary": result.secondary_source,
                    "missing_in_secondary": int(result.missing_in_secondary),
                },
            )
        )

    return issues
