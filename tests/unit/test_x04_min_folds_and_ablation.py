"""X04 counterexamples: reject single-fold admission and run end-to-end PIT/ablation pipeline."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from research.factor.selection import record_multifreq_telemetry


def test_x04_multifreq_rejects_single_fold() -> None:
    """Counterexample: fold_ic_deltas=[0.01] (1 fold) must NOT pass stability gate."""
    res = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=100,
        actual_rows=100,
        peak_rss_mb=128.0,
        elapsed_sec=0.5,
        oos_ic_delta=0.01,
        fold_ic_deltas=[0.01],
    )
    assert res["admit_multifreq"] is False
    assert any("insufficient_folds" in r for r in res["rejection_reasons"])


def test_x04_end_to_end_same_model_same_fold_family_ablation(tmp_path: Path) -> None:
    """End-to-end: PIT disclosures + mature labels + fit-only selection + same-fold ablation."""
    from research.factor.selection import run_end_to_end_family_ablation
    from tests.unit.test_v01_experiment_store import _synthetic_panel_and_bars

    panel, features, _bars = _synthetic_panel_and_bars()
    rng = np.random.default_rng(7)
    panel = panel.copy()
    panel["f_noise"] = rng.normal(size=len(panel))
    # Make f1 strongly predictive so fit-only admission retains f1
    valid_t = panel["target"].notna()
    panel.loc[valid_t, "f1"] = panel.loc[valid_t, "target"] * 50.0 + rng.normal(
        0, 0.05, int(valid_t.sum())
    )

    disclosures = pd.DataFrame(
        {
            "ticker": [
                "000001.SZ",
                "000002.SZ",
                "600000.SH",
                "600036.SH",
                "000651.SZ",
                "000333.SZ",
            ],
            "report_period": ["2023-12-31"] * 6,
            "ann_date": ["2024-01-10"] * 6,
            "pit_profit": [100.0, 200.0, 150.0, 300.0, 250.0, 180.0],
        }
    )
    folds = [
        {
            "fold_id": "f0",
            "fit_end": "2024-01-25",
            "eval_start": "2024-01-26",
            "eval_end": "2024-02-05",
        },
        {
            "fold_id": "f1",
            "fit_end": "2024-02-05",
            "eval_start": "2024-02-06",
            "eval_end": "2024-02-15",
        },
    ]
    report = run_end_to_end_family_ablation(
        panel,
        {"BASE": ["f1", "f2"], "NOISE": ["f_noise"]},
        folds=folds,
        store_dir=tmp_path / "x04_store",
        experiment_id="x04_abl",
        disclosures=disclosures,
        pit_value_cols=["pit_profit"],
        min_coverage=0.5,
        min_rank_ic=0.05,
    )
    assert len(report["fold_selections"]) == 2
    assert len(report["comparisons"]) == 2
    for sel in report["fold_selections"]:
        assert Path(sel["selection_path"]).is_file()
        assert "f1" in sel["selected_features"]
