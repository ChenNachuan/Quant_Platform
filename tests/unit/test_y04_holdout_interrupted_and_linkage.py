"""Y04 counterexample: holdout interrupted status on report write failure & real batch_id/run_ids linkage."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from research.ml.experiment import HoldoutGuard, run_model_family_comparison


def _make_synthetic_panel_and_bars() -> tuple[pd.DataFrame, pd.DataFrame]:
    dates = pd.bdate_range("2024-01-02", periods=30)
    tickers = ["000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ"]
    rng = np.random.default_rng(11)
    p_rows = []
    b_rows = []
    for i, d in enumerate(dates):
        avail = dates[i + 1] if i + 1 < len(dates) else pd.NaT
        for j, t in enumerate(tickers):
            f1 = float(j + 0.05 * rng.standard_normal())
            p_rows.append(
                {
                    "date": d,
                    "ticker": t,
                    "f1": f1,
                    "target": 0.01 * f1,
                    "label_available_at": avail,
                }
            )
            px = 10.0 + 0.1 * i + 0.2 * j
            b_rows.append(
                {
                    "date": d,
                    "ticker": t,
                    "open": px,
                    "high": px + 0.2,
                    "low": px - 0.2,
                    "close": px,
                    "volume": 1_000_000.0,
                }
            )
    return pd.DataFrame(p_rows), pd.DataFrame(b_rows)


def test_y04_report_write_failure_marks_holdout_interrupted_and_tracks_run_ids(
    tmp_path: Path,
) -> None:
    panel, bars = _make_synthetic_panel_and_bars()
    real_write_text = Path.write_text

    def _fail_comparison_report(self: Path, data: str, *args, **kwargs):
        if self.name.startswith("comparison_report_"):
            raise OSError("simulated disk full during comparison_report write")
        return real_write_text(self, data, *args, **kwargs)

    with (
        patch.object(Path, "write_text", _fail_comparison_report),
        pytest.raises(OSError, match="simulated disk full"),
    ):
        run_model_family_comparison(
            panel,
            bars,
            store_dir=tmp_path,
            families={"BASE": ["f1"]},
            models=("linear",),
            train_end="2024-01-31",
            val_start="2024-02-01",
            val_end="2024-02-05",
            test_start="2024-02-06",
            test_end="2024-02-08",
            split_tag="holdout",
            holdout_id="y04_h1",
        )

    rec = HoldoutGuard(tmp_path).get_record("y04_h1")
    assert rec is not None
    assert rec["status"] == "interrupted", (
        f"expected interrupted, got {rec['status']!r}"
    )
    assert rec.get("batch_id"), f"missing batch_id in holdout record: {rec}"
    assert len(rec.get("run_ids", [])) == 1, f"expected 1 traced run_id: {rec}"
    # Re-evaluating the same holdout range MUST still be rejected
    with pytest.raises(RuntimeError, match="single-evaluation guard"):
        run_model_family_comparison(
            panel,
            bars,
            store_dir=tmp_path,
            families={"BASE": ["f1"]},
            models=("linear",),
            train_end="2024-01-31",
            val_start="2024-02-01",
            val_end="2024-02-05",
            test_start="2024-02-06",
            test_end="2024-02-08",
            split_tag="holdout",
            holdout_id="y04_h2_overlap",
        )
