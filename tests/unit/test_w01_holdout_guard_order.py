"""W01 counterexamples: HoldoutGuard must block BEFORE loading/predicting/evaluating."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from research.ml.experiment import HoldoutGuard, run_model_family_comparison
from strategies.stock.transalpha import train as train_mod
from strategies.stock.transalpha.config import ExperimentConfig
from tests.unit.test_v01_experiment_store import _synthetic_panel_and_bars


def test_w01_train_main_blocks_before_holdout_evaluation(
    tmp_path: Path, monkeypatch
) -> None:
    """Counterexample: second holdout run with renamed id must NOT call evaluate_stratified_ic."""
    panel, features, bars = _synthetic_panel_and_bars()
    monkeypatch.chdir(tmp_path)
    cfg = ExperimentConfig(
        mode="full_16f", seq_len=3, d_model=8, epochs=1, top_k=2, buffer_k=4
    )
    monkeypatch.setattr(
        ExperimentConfig, "train_start", property(lambda self: "2024-01-02")
    )
    monkeypatch.setattr(
        ExperimentConfig, "train_end", property(lambda self: "2024-02-01")
    )
    monkeypatch.setattr(
        ExperimentConfig, "val_start", property(lambda self: "2024-02-02")
    )
    monkeypatch.setattr(
        ExperimentConfig, "val_end", property(lambda self: "2024-02-12")
    )
    monkeypatch.setattr(
        ExperimentConfig, "test_start", property(lambda self: "2024-02-13")
    )
    monkeypatch.setattr(
        ExperimentConfig, "test_end", property(lambda self: "2024-02-26")
    )

    real_eval = train_mod.evaluate_stratified_ic
    real_load = lambda _cfg: (panel, features, bars)  # noqa: E731
    counts = {"eval": 0, "load": 0}

    def counting_eval(*args, **kwargs):
        counts["eval"] += 1
        return real_eval(*args, **kwargs)

    def counting_load(c):
        counts["load"] += 1
        return real_load(c)

    with (
        patch.object(train_mod, "_load_experiment_panel", side_effect=counting_load),
        patch.object(train_mod, "evaluate_stratified_ic", side_effect=counting_eval),
        patch.object(train_mod, "ExperimentConfig", return_value=cfg),
    ):
        train_mod.main(
            [
                "--experiment-id",
                "w01_ho1",
                "--store-dir",
                str(tmp_path / "runs"),
                "--split-tag",
                "holdout",
                "--holdout-id",
                "ho_a",
            ]
        )
        assert counts["eval"] == 2
        assert counts["load"] == 1

        with pytest.raises(RuntimeError, match="Holdout"):
            train_mod.main(
                [
                    "--experiment-id",
                    "w01_ho2",
                    "--store-dir",
                    str(tmp_path / "runs"),
                    "--split-tag",
                    "holdout",
                    "--holdout-id",
                    "ho_b_renamed",
                ]
            )
        # MUST NOT have increased load or eval counts on blocked second attempt!
        assert counts["eval"] == 2
        assert counts["load"] == 1


def test_w01_holdout_guard_lifecycle_and_comparison_entry(tmp_path: Path) -> None:
    """Verify reserved -> accessed -> completed states and comparison holdout block."""
    guard = HoldoutGuard(tmp_path)
    guard.claim_evaluation("ho_life", start="2026-07-01", end="2026-11-27", run_id="r1")
    rec = guard.get_record("ho_life")
    assert rec is not None and rec["status"] == "reserved"
    guard.mark_status("ho_life", "accessed")
    assert guard.get_record("ho_life")["status"] == "accessed"
    guard.mark_status("ho_life", "completed")
    assert guard.get_record("ho_life")["status"] == "completed"

    # Comparison entrypoint must also enforce holdout guard before accessing panel
    panel, features, bars = _synthetic_panel_and_bars()
    with pytest.raises(RuntimeError, match="Holdout"):
        run_model_family_comparison(
            panel,
            bars,
            store_dir=tmp_path,
            families={"BASE": features},
            models=("linear",),
            train_end="2024-02-01",
            val_start="2024-02-02",
            val_end="2024-02-12",
            test_start="2026-07-01",
            test_end="2026-11-27",
            split_tag="holdout",
            holdout_id="ho_cmp_renamed",
        )
