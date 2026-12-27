"""P06 counterexamples and verification tests for experiment reproducibility and comparison."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from strategies.stock.transalpha.config import ExperimentConfig


def test_p06_paper_baseline_must_reject_variant_architecture() -> None:
    """Counterexample: paper_baseline preset must not silently run variant modules."""
    from research.ml.experiment import freeze_manifest, new_run_id

    cfg = ExperimentConfig.paper_baseline()
    assert cfg.architecture_preset == "paper_baseline"
    assert cfg.head_type == "mlp"
    assert cfg.tau == pytest.approx(1e-3)
    assert cfg.use_temporal_decay is False
    assert cfg.pool_mode == "last_max"

    with pytest.raises(ValueError, match="paper_baseline"):
        ExperimentConfig(
            architecture_preset="paper_baseline",
            head_type="rankglu",
        )

    manifest = freeze_manifest(
        commit="b0384e4",
        universe_asof="2025-06-30",
        features=cfg.feature_names,
        data_version="v2",
        folds={"train_years": 4},
        label="forward_open_return_1d",
        costs={"round_trip_bps": 30.2},
        seeds=(7, 42),
        model_name="TransAlpha",
        feature_family="BASE",
        architecture_preset=cfg.architecture_preset,
        effective_config=cfg.to_effective_dict(),
    )
    id1 = new_run_id(manifest, "TransAlpha", "BASE")
    id2 = new_run_id(manifest, "TransAlpha", "BASE")
    assert id1 != id2


def test_p06_replay_does_not_overwrite_and_holdout_evaluates_once(tmp_path) -> None:
    """Counterexample: replaying same config must not overwrite; holdout evaluates once."""
    from research.ml.experiment import (
        HoldoutGuard,
        freeze_manifest,
        new_run_id,
        save_experiment_run,
    )

    cfg = ExperimentConfig()
    manifest = freeze_manifest(
        commit="b0384e4",
        universe_asof="2025-06-30",
        features=cfg.feature_names,
        data_version="v2",
        folds={"train_years": 4},
        label="forward_open_return_1d",
        costs={"round_trip_bps": 30.2},
        seeds=(7,),
        model_name="TransAlpha",
        feature_family="BASE",
        architecture_preset=cfg.architecture_preset,
        effective_config=cfg.to_effective_dict(),
        split_tag="holdout",
    )
    scores = pd.DataFrame(
        {
            "date": [pd.Timestamp("2025-06-02").date()],
            "ticker": ["000001.SZ"],
            "score": [0.5],
        }
    )
    fills = pd.DataFrame(
        {
            "date": [pd.Timestamp("2025-06-03").date()],
            "ticker": ["000001.SZ"],
            "shares": [100.0],
        }
    )
    nav = pd.Series(
        [1.0, 1.01],
        index=[pd.Timestamp("2025-06-02").date(), pd.Timestamp("2025-06-03").date()],
    )

    run1 = new_run_id(manifest, "TransAlpha", "BASE")
    run2 = new_run_id(manifest, "TransAlpha", "BASE")
    p1 = save_experiment_run(
        tmp_path,
        run1,
        manifest,
        cfg.to_effective_dict(),
        scores,
        fills,
        nav,
        {"ic": 0.05},
    )
    p2 = save_experiment_run(
        tmp_path,
        run2,
        manifest,
        cfg.to_effective_dict(),
        scores,
        fills,
        nav,
        {"ic": 0.05},
    )
    assert p1.exists() and p2.exists() and p1 != p2

    with pytest.raises(FileExistsError):
        save_experiment_run(
            tmp_path,
            run1,
            manifest,
            cfg.to_effective_dict(),
            scores,
            fills,
            nav,
            {"ic": 0.05},
        )

    guard = HoldoutGuard(tmp_path)
    guard.claim_evaluation(
        "holdout_2026h2", start="2026-07-01", end="2026-11-27", run_id=run1
    )
    with pytest.raises(RuntimeError, match="Holdout"):
        guard.claim_evaluation(
            "holdout_2026h2", start="2026-07-01", end="2026-11-27", run_id=run2
        )


def test_p06_paired_date_comparison_and_diagnostics() -> None:
    """Counterexample: paired date comparison reports coverage diff & block bootstrap."""
    from research.backtest_metrics import (
        compare_paired_dates,
        compute_quantile_buckets,
    )

    dates_a = pd.bdate_range("2025-01-02", periods=30).date
    dates_b = pd.bdate_range("2025-01-06", periods=30).date
    rng = np.random.default_rng(7)
    s_a = pd.Series(rng.normal(0.001, 0.01, len(dates_a)), index=dates_a)
    s_b = pd.Series(rng.normal(0.000, 0.01, len(dates_b)), index=dates_b)

    cmp_res = compare_paired_dates(
        s_a, s_b, block_bootstrap=True, block_size=5, n_boot=200, random_state=7
    )
    assert cmp_res["n_common_dates"] < len(dates_a)
    assert cmp_res["n_a_only_dates"] > 0
    assert cmp_res["n_b_only_dates"] > 0
    assert "bootstrap_p_value" in cmp_res
    assert 0.0 <= cmp_res["bootstrap_p_value"] <= 1.0

    # Top 1/5/10% quantile buckets
    panel = pd.DataFrame(
        {
            "date": [dates_a[0]] * 100,
            "ticker": [f"{i:06d}.SZ" for i in range(100)],
            "score": np.linspace(-1.0, 1.0, 100),
            "target": np.linspace(-0.02, 0.02, 100),
        }
    )
    buckets = compute_quantile_buckets(
        panel[["date", "ticker", "score"]], panel[["date", "ticker", "target"]]
    )
    assert (
        buckets["top_1pct_mean_return"]
        > buckets["top_5pct_mean_return"]
        > buckets["top_10pct_mean_return"]
    )
