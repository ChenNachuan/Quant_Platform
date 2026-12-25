"""Fit-only factor family ablation, isolated selection persistence, and multifreq telemetry."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


def ablate_families(
    fit_panel: pd.DataFrame,
    candidates_by_family: dict[str, list[str]],
    *,
    target_col: str = "target",
    date_col: str = "date",
    min_coverage: float = 0.5,
    min_rank_ic: float = 0.01,
) -> dict[str, Any]:
    """Run quality checks and fit-only family ablation without touching production registry."""
    selected: list[str] = []
    rejected: dict[str, str] = {}
    family_summary: dict[str, dict[str, Any]] = {}

    if target_col not in fit_panel.columns:
        raise ValueError(f"fit_panel is missing target column {target_col!r}")

    for family, cols in candidates_by_family.items():
        fam_selected: list[str] = []
        fam_ics: list[float] = []
        for col in cols:
            if col not in fit_panel.columns:
                rejected[col] = "missing_column"
                continue
            series = pd.to_numeric(fit_panel[col], errors="coerce")
            cov = float(series.notna().mean()) if len(series) else 0.0
            if cov < min_coverage:
                rejected[col] = f"low_coverage:{cov:.3f}<{min_coverage:.3f}"
                continue
            if float(series.std(ddof=0) or 0.0) <= 0.0:
                rejected[col] = "zero_variance"
                continue

            ic_vals: list[float] = []
            for _, grp in fit_panel.groupby(date_col):
                sub = grp[[col, target_col]].dropna()
                if (
                    len(sub) >= 2
                    and sub[col].nunique() > 1
                    and sub[target_col].nunique() > 1
                ):
                    ic_vals.append(
                        float(sub[col].corr(sub[target_col], method="spearman"))
                    )
            mean_ic = float(np.mean(ic_vals)) if ic_vals else 0.0
            if abs(mean_ic) < min_rank_ic:
                rejected[col] = f"low_abs_ic:{abs(mean_ic):.4f}<{min_rank_ic:.4f}"
                continue
            selected.append(col)
            fam_selected.append(col)
            fam_ics.append(mean_ic)

        family_summary[family] = {
            "candidate_count": len(cols),
            "selected_count": len(fam_selected),
            "selected": fam_selected,
            "mean_ic": float(np.mean(fam_ics)) if fam_ics else float("nan"),
        }

    return {
        "selected_features": selected,
        "rejected_features": rejected,
        "family_summary": family_summary,
    }


def save_experiment_selection(
    store_dir: str | Path,
    experiment_id: str,
    selection_result: dict[str, Any],
) -> Path:
    """Persist per-experiment selected features separately from production registry."""
    out_dir = Path(store_dir) / "experiment_selections"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{experiment_id}.json"
    payload = {
        "experiment_id": experiment_id,
        "saved_at": datetime.now(timezone.utc).isoformat(),
        **selection_result,
    }
    out_path.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    return out_path


def run_fit_only_factor_admission(
    panel: pd.DataFrame,
    candidates_by_family: dict[str, list[str]],
    *,
    fit_end: str,
    store_dir: str | Path,
    experiment_id: str,
    date_col: str = "date",
    target_col: str = "target",
    min_coverage: float = 0.5,
    min_rank_ic: float = 0.01,
    require_maturity_metadata: bool = True,
) -> dict[str, Any]:
    """Run fit-only family ablation strictly up to ``fit_end`` (never touching holdout)."""
    if require_maturity_metadata and "label_available_at" not in panel.columns:
        raise ValueError(
            "run_fit_only_factor_admission requires 'label_available_at' maturity metadata"
        )
    work = panel.copy()
    work[date_col] = pd.to_datetime(work[date_col])
    cutoff = pd.Timestamp(fit_end)
    fit_panel = work.loc[work[date_col] <= cutoff].copy()
    if "label_available_at" in fit_panel.columns:
        avail = pd.to_datetime(fit_panel["label_available_at"])
        fit_panel = fit_panel.loc[avail.notna() & (avail <= cutoff)].copy()

    result = ablate_families(
        fit_panel,
        candidates_by_family,
        target_col=target_col,
        date_col=date_col,
        min_coverage=min_coverage,
        min_rank_ic=min_rank_ic,
    )
    out_path = save_experiment_selection(store_dir, experiment_id, result)
    result["selection_path"] = str(out_path)
    return result


def record_multifreq_telemetry(
    *,
    source_freq: str,
    target_freq: str,
    expected_rows: int,
    actual_rows: int,
    peak_rss_mb: float,
    elapsed_sec: float,
    oos_ic_delta: float,
    effective_samples: int | None = None,
    fold_ic_deltas: list[float] | tuple[float, ...] | None = None,
    min_coverage: float = 0.8,
    min_effective_samples: int = 20,
    min_oos_ic_delta: float = 0.001,
    min_positive_fold_ratio: float = 0.6,
    max_peak_rss_mb: float | None = None,
    max_elapsed_sec: float | None = None,
) -> dict[str, Any]:
    """Record snapshot-to-minute coverage, memory, runtime, and multi-gate admission."""
    coverage = float(actual_rows / expected_rows) if expected_rows > 0 else 0.0
    eff_samples = int(actual_rows if effective_samples is None else effective_samples)
    reasons: list[str] = []
    if actual_rows <= 0 or coverage < min_coverage:
        reasons.append(f"low_coverage:{coverage:.4f}<{min_coverage:.4f}")
    if eff_samples < min_effective_samples:
        reasons.append(f"low_effective_samples:{eff_samples}<{min_effective_samples}")
    delta_val = float(oos_ic_delta)
    if not np.isfinite(delta_val):
        reasons.append("non_finite_oos_ic_delta")
    elif delta_val < min_oos_ic_delta:
        reasons.append(f"low_oos_ic_delta:{delta_val:.6f}<{min_oos_ic_delta:.6f}")
    if fold_ic_deltas is None:
        reasons.append("missing_fold_ic_deltas")
    elif len(fold_ic_deltas) == 0:
        reasons.append("empty_fold_ic_deltas")
    else:
        fold_arr = np.asarray(fold_ic_deltas, dtype=np.float64)
        if not np.all(np.isfinite(fold_arr)):
            reasons.append("non_finite_fold_ic_deltas")
        else:
            pos_ratio = float(np.mean(fold_arr > 0.0))
            if pos_ratio < min_positive_fold_ratio:
                reasons.append(
                    f"unstable_folds:{pos_ratio:.2f}<{min_positive_fold_ratio:.2f}"
                )
    if not np.isfinite(float(peak_rss_mb)):
        reasons.append("non_finite_peak_rss_mb")
    elif max_peak_rss_mb is not None and float(peak_rss_mb) > max_peak_rss_mb:
        reasons.append(f"memory_exceeded:{peak_rss_mb:.1f}>{max_peak_rss_mb:.1f}")
    if not np.isfinite(float(elapsed_sec)):
        reasons.append("non_finite_elapsed_sec")
    elif max_elapsed_sec is not None and float(elapsed_sec) > max_elapsed_sec:
        reasons.append(f"elapsed_exceeded:{elapsed_sec:.2f}>{max_elapsed_sec:.2f}")

    return {
        "source_freq": source_freq,
        "target_freq": target_freq,
        "expected_rows": int(expected_rows),
        "actual_rows": int(actual_rows),
        "effective_samples": eff_samples,
        "coverage": coverage,
        "peak_rss_mb": float(peak_rss_mb),
        "elapsed_sec": float(elapsed_sec),
        "oos_ic_delta": float(oos_ic_delta),
        "rejection_reasons": reasons,
        "admit_multifreq": len(reasons) == 0,
    }
