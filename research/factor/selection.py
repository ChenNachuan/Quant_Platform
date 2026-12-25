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
    min_folds: int = 2,
    min_positive_fold_ratio: float = 0.6,
    max_peak_rss_mb: float | None = None,
    max_elapsed_sec: float | None = None,
) -> dict[str, Any]:
    """Record snapshot-to-minute coverage, memory, runtime, and multi-gate admission."""
    if int(min_folds) < 2:
        raise ValueError(
            f"min_folds must be >= 2 to enforce multi-fold stability gate, got {min_folds}"
        )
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
    elif len(fold_ic_deltas) < int(min_folds):
        reasons.append(f"insufficient_folds:{len(fold_ic_deltas)}<{int(min_folds)}")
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


def _merge_pit_as_of(
    panel: pd.DataFrame,
    disclosures: pd.DataFrame,
    pit_value_cols: list[str],
    *,
    date_col: str = "date",
    ticker_col: str = "ticker",
    decision_time_col: str = "decision_time",
) -> pd.DataFrame:
    """Attach PIT disclosures strictly as-of each row's own decision_time (or date)."""
    from research.factor.pit import select_pit_vintage

    work = panel.copy()
    for col in pit_value_cols:
        work[col] = np.nan

    asof_col = decision_time_col if decision_time_col in work.columns else date_col
    asof_series = pd.to_datetime(work[asof_col])
    for dt_val in sorted(asof_series.dropna().unique()):
        vintage = select_pit_vintage(disclosures, pd.Timestamp(dt_val))
        if vintage.empty:
            continue
        latest_pit = vintage.sort_values(
            [ticker_col, "report_period"], kind="mergesort"
        ).drop_duplicates(subset=[ticker_col], keep="last")
        mask = asof_series == dt_val
        row_tickers = work.loc[mask, ticker_col]
        for col in pit_value_cols:
            if col in latest_pit.columns:
                mapping = latest_pit.set_index(ticker_col)[col]
                work.loc[mask, col] = row_tickers.map(mapping)
    return work


def run_end_to_end_family_ablation(
    panel: pd.DataFrame,
    candidates_by_family: dict[str, list[str]],
    *,
    folds: list[dict[str, str]],
    store_dir: str | Path,
    experiment_id: str,
    disclosures: pd.DataFrame | None = None,
    pit_value_cols: list[str] | None = None,
    min_coverage: float = 0.5,
    min_rank_ic: float = 0.01,
) -> dict[str, Any]:
    """Run per-fold PIT as-of join, fit-only admission, and same-model family ablation."""
    from research.backtest_metrics import evaluate_stratified_ic
    from research.ml.experiment import train_linear_baseline

    fold_selections: list[dict[str, Any]] = []
    comparisons: list[dict[str, Any]] = []
    all_families = dict(candidates_by_family)
    base_name = next(iter(all_families))

    for fold in folds:
        fold_id = str(fold["fold_id"])
        fit_end = str(fold["fit_end"])
        eval_start = str(fold["eval_start"])
        eval_end = str(fold["eval_end"])

        work = panel.copy()
        work["date"] = pd.to_datetime(work["date"])
        # Clip strictly to <= eval_end BEFORE any PIT join, feature admission, or model prediction.
        work = work.loc[work["date"] <= pd.Timestamp(eval_end)].copy()
        if disclosures is not None and pit_value_cols:
            work = _merge_pit_as_of(work, disclosures, pit_value_cols)

        sel = run_fit_only_factor_admission(
            work,
            all_families,
            fit_end=fit_end,
            store_dir=store_dir,
            experiment_id=f"{experiment_id}_{fold_id}",
            min_coverage=min_coverage,
            min_rank_ic=min_rank_ic,
            require_maturity_metadata=True,
        )
        sel["fold_id"] = fold_id
        fold_selections.append(sel)

        eval_targets = work.loc[
            (work["date"] >= pd.Timestamp(eval_start))
            & (work["date"] <= pd.Timestamp(eval_end)),
            ["date", "ticker", "target"],
        ].copy()
        selected_set = set(sel["selected_features"])
        base_selected = [c for c in all_families[base_name] if c in selected_set]

        fold_scores: dict[str, dict[str, float]] = {}
        family_status: dict[str, dict[str, Any]] = {}
        for fam_name, fam_cols in all_families.items():
            fam_selected = [c for c in fam_cols if c in selected_set]
            if fam_name == base_name:
                use_cols = list(base_selected)
                no_admitted_new = len(fam_selected) == 0
            else:
                use_cols = list(dict.fromkeys([*base_selected, *fam_selected]))
                no_admitted_new = len(fam_selected) == 0

            if not use_cols:
                fold_scores[fam_name] = {}
                family_status[fam_name] = {
                    "status": "no_admitted_features",
                    "no_admitted_new_features": True,
                    "used_features": [],
                    "admitted_family_features": [],
                }
                continue

            if no_admitted_new:
                status = "no_admitted_new_features"
            else:
                status = "ok"

            preds = train_linear_baseline(
                work,
                use_cols,
                train_end=fit_end,
                prediction_start=eval_start,
            )
            preds["date"] = pd.to_datetime(preds["date"])
            preds = preds.loc[preds["date"] <= pd.Timestamp(eval_end)].copy()
            fold_scores[fam_name] = evaluate_stratified_ic(preds, eval_targets)
            family_status[fam_name] = {
                "status": status,
                "no_admitted_new_features": no_admitted_new,
                "used_features": list(use_cols),
                "admitted_family_features": list(fam_selected),
            }
        comparisons.append(
            {
                "fold_id": fold_id,
                "family_ic": fold_scores,
                "family_status": family_status,
            }
        )

    return {
        "experiment_id": experiment_id,
        "fold_selections": fold_selections,
        "comparisons": comparisons,
    }
