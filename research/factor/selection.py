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


def record_multifreq_telemetry(
    *,
    source_freq: str,
    target_freq: str,
    expected_rows: int,
    actual_rows: int,
    peak_rss_mb: float,
    elapsed_sec: float,
    oos_ic_delta: float,
) -> dict[str, Any]:
    """Record snapshot-to-minute coverage, memory, runtime, and OOS admission gate."""
    coverage = float(actual_rows / expected_rows) if expected_rows > 0 else 0.0
    return {
        "source_freq": source_freq,
        "target_freq": target_freq,
        "expected_rows": int(expected_rows),
        "actual_rows": int(actual_rows),
        "coverage": coverage,
        "peak_rss_mb": float(peak_rss_mb),
        "elapsed_sec": float(elapsed_sec),
        "oos_ic_delta": float(oos_ic_delta),
        "admit_multifreq": bool(oos_ic_delta > 0.0),
    }
