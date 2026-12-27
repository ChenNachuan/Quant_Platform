"""Y01 counterexamples: per-row PIT as-of, selected_features enforcement, eval_end clip, min_folds >= 2."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from research.factor.selection import (
    record_multifreq_telemetry,
    run_end_to_end_family_ablation,
)
from research.ml import experiment as exp_mod


def _make_panel_and_disclosures() -> tuple[pd.DataFrame, pd.DataFrame]:
    dates = pd.bdate_range("2024-01-02", periods=40)
    tickers = ["000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ"]
    rows = []
    rng = np.random.default_rng(7)
    for i, d in enumerate(dates):
        avail = dates[i + 1] if i + 1 < len(dates) else pd.NaT
        for j, t in enumerate(tickers):
            f1 = float(j + 0.1 * rng.standard_normal())
            rows.append(
                {
                    "date": d,
                    "ticker": t,
                    "f1": f1,
                    "bad": 1.0,  # constant feature -> must be rejected as zero_variance
                    "target": 0.01 * f1 + 0.001 * rng.standard_normal(),
                    "label_available_at": avail,
                }
            )
    panel = pd.DataFrame(rows)

    # Announced on 2024-01-10 (conservative EOD), so MUST NOT appear on 2024-01-02!
    disclosures = pd.DataFrame(
        [
            {
                "ticker": "000001.SZ",
                "report_period": "2023-12-31",
                "ann_date": "2024-01-10",
                "profit": 100.0,
            },
            {
                "ticker": "000002.SZ",
                "report_period": "2023-12-31",
                "ann_date": "2024-01-10",
                "profit": 200.0,
            },
            {
                "ticker": "000003.SZ",
                "report_period": "2023-12-31",
                "ann_date": "2024-01-10",
                "profit": 300.0,
            },
            {
                "ticker": "000004.SZ",
                "report_period": "2023-12-31",
                "ann_date": "2024-01-10",
                "profit": 400.0,
            },
        ]
    )
    return panel, disclosures


def test_y01_pit_asof_no_backfill_and_selected_features_and_eval_end_clip(
    tmp_path: Path,
) -> None:
    panel, disclosures = _make_panel_and_disclosures()
    captured_calls: list[dict[str, object]] = []
    real_train = exp_mod.train_linear_baseline

    def _spy_train(work_df, feature_cols, *args, **kwargs):
        captured_calls.append(
            {
                "feature_cols": list(feature_cols),
                "max_date": pd.to_datetime(work_df["date"]).max(),
                "jan02_profit": work_df.loc[
                    (pd.to_datetime(work_df["date"]) == pd.Timestamp("2024-01-02"))
                    & (work_df["ticker"] == "000001.SZ"),
                    "profit",
                ].tolist(),
                "jan11_profit": work_df.loc[
                    (pd.to_datetime(work_df["date"]) == pd.Timestamp("2024-01-11"))
                    & (work_df["ticker"] == "000001.SZ"),
                    "profit",
                ].tolist(),
            }
        )
        return real_train(work_df, feature_cols, *args, **kwargs)

    with patch.object(exp_mod, "train_linear_baseline", side_effect=_spy_train):
        res = run_end_to_end_family_ablation(
            panel,
            candidates_by_family={
                "BASE": ["f1"],
                "BASE_PIT": ["profit", "bad"],
                "EMPTY_FAM": ["bad"],
            },
            folds=[
                {
                    "fold_id": "f0",
                    "fit_end": "2024-01-25",
                    "eval_start": "2024-01-26",
                    "eval_end": "2024-02-05",
                }
            ],
            store_dir=tmp_path,
            experiment_id="y01_exp",
            disclosures=disclosures,
            pit_value_cols=["profit"],
            min_coverage=0.3,
            min_rank_ic=0.0,
        )

    assert len(captured_calls) >= 2
    for call in captured_calls:
        # 1) 2024-01-10 disclosure must NOT backfill 2024-01-02
        assert all(pd.isna(v) for v in call["jan02_profit"]), (
            f"PIT backfill leak on 2024-01-02: {call['jan02_profit']}"
        )
        # 2) After announcement (2024-01-11), profit MUST be visible
        assert call["jan11_profit"] == [100.0]
        # 3) Constant rejected feature 'bad' must NOT enter model
        assert "bad" not in call["feature_cols"], (
            f"rejected feature 'bad' leaked into model: {call['feature_cols']}"
        )
        # 4) Panel passed to model must be clipped to <= eval_end (2024-02-05)
        assert call["max_date"] <= pd.Timestamp("2024-02-05"), (
            f"panel passed to model exceeded eval_end: {call['max_date']}"
        )

    # Family with zero admitted new features must be explicitly flagged
    assert "bad" in res["fold_selections"][0]["rejected_features"]
    empty_meta = res["comparisons"][0].get("family_status", {}).get("EMPTY_FAM", {})
    assert empty_meta.get("no_admitted_new_features") is True


def test_y01_min_folds_less_than_two_rejected() -> None:
    with pytest.raises(ValueError, match="min_folds"):
        record_multifreq_telemetry(
            source_freq="3s",
            target_freq="1m",
            expected_rows=100,
            actual_rows=100,
            peak_rss_mb=100.0,
            elapsed_sec=1.0,
            oos_ic_delta=0.01,
            effective_samples=100,
            fold_ic_deltas=[0.01],
            min_folds=1,
        )
