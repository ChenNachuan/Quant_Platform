"""W04 counterexamples: reject missing fold evidence, NaN deltas, and missing maturity metadata."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from research.factor.selection import (
    record_multifreq_telemetry,
    run_fit_only_factor_admission,
)


def test_w04_multifreq_rejects_missing_folds_and_nan_delta() -> None:
    """Counterexample: missing fold_ic_deltas or NaN oos_ic_delta must NOT be admitted."""
    res_no_folds = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=100,
        actual_rows=100,
        peak_rss_mb=128.0,
        elapsed_sec=0.5,
        oos_ic_delta=0.01,
    )
    assert res_no_folds["admit_multifreq"] is False
    assert "missing_fold_ic_deltas" in res_no_folds["rejection_reasons"]

    res_nan = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=100,
        actual_rows=100,
        peak_rss_mb=128.0,
        elapsed_sec=0.5,
        oos_ic_delta=float("nan"),
        fold_ic_deltas=[0.01, 0.02],
    )
    assert res_nan["admit_multifreq"] is False
    assert "non_finite_oos_ic_delta" in res_nan["rejection_reasons"]

    res_ok = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=100,
        actual_rows=100,
        peak_rss_mb=128.0,
        elapsed_sec=0.5,
        oos_ic_delta=0.01,
        fold_ic_deltas=[0.008, 0.012, 0.010],
    )
    assert res_ok["admit_multifreq"] is True
    assert res_ok["rejection_reasons"] == []


def test_w04_fit_only_admission_requires_maturity_metadata(tmp_path: Path) -> None:
    """Counterexample: missing label_available_at must fail fast by default."""
    panel = pd.DataFrame(
        {
            "date": [pd.Timestamp("2025-01-02")] * 10,
            "ticker": [f"{i:06d}.SZ" for i in range(10)],
            "f1": np.linspace(0, 1, 10),
            "target": np.linspace(0, 0.01, 10),
        }
    )
    with pytest.raises(ValueError, match="label_available_at"):
        run_fit_only_factor_admission(
            panel,
            {"BASE": ["f1"]},
            fit_end="2025-01-10",
            store_dir=tmp_path,
            experiment_id="w04_missing_meta",
        )
