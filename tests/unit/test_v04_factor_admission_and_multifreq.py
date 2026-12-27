"""V04 counterexamples and integration tests for multifreq gate and fit-only factor admission."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from research.factor.selection import record_multifreq_telemetry


def test_v04_multifreq_rejects_zero_coverage_and_unstable_tiny_delta() -> None:
    """Counterexample: 0 actual_rows or tiny/unstable oos_ic_delta must NOT be admitted."""
    res_zero = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=100,
        actual_rows=0,
        peak_rss_mb=256.0,
        elapsed_sec=0.5,
        oos_ic_delta=0.00001,
    )
    assert res_zero["admit_multifreq"] is False
    assert len(res_zero["rejection_reasons"]) > 0

    res_unstable = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=100,
        actual_rows=95,
        effective_samples=95,
        peak_rss_mb=256.0,
        elapsed_sec=0.5,
        oos_ic_delta=0.005,
        fold_ic_deltas=[0.02, -0.015, 0.01, -0.005],
        min_positive_fold_ratio=0.75,
    )
    assert res_unstable["admit_multifreq"] is False


def test_v04_fit_only_factor_admission_with_pit_and_holdout_isolation(
    tmp_path: Path,
) -> None:
    """Integration: PIT quarterly TTM -> fit-only family ablation -> holdout isolation."""
    from research.factor.pit import (
        require_four_consecutive_quarters,
        select_pit_vintage,
        ytd_to_quarter,
    )
    from research.factor.selection import run_fit_only_factor_admission

    rng = np.random.default_rng(7)
    # Build PIT quarterly disclosures for 6 tickers over 4 quarters in 2024
    tickers = [f"{i:06d}.SZ" for i in range(6)]
    disc_rows = []
    q_dates = ["2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31"]
    ann_dates = ["2024-04-20", "2024-08-20", "2024-10-20", "2025-01-05"]
    for t_idx, t in enumerate(tickers):
        cum = 0.0
        for qd, ad in zip(q_dates, ann_dates, strict=True):
            cum += 10.0 * (t_idx + 1)
            disc_rows.append(
                {
                    "ticker": t,
                    "report_period": qd,
                    "ann_date": ad,
                    "net_profit_ytd": cum,
                }
            )
    disclosures = pd.DataFrame(disc_rows)
    v = select_pit_vintage(disclosures, "2025-01-10")
    q = ytd_to_quarter(v, ["net_profit_ytd"], reset_at_fiscal_year=True)
    ttm = require_four_consecutive_quarters(q, ["net_profit_ytd_q"])
    latest_ttm = ttm.sort_values(["ticker", "report_period"]).drop_duplicates(
        subset=["ticker"], keep="last"
    )[["ticker", "net_profit_ytd_q_ttm"]]

    # Build panel with fit period (Jan 2025) and holdout period (Feb 2025)
    dates = [date(2025, 1, 2) + timedelta(days=i) for i in range(25)]
    dates = [d for d in dates if d.weekday() < 5]
    panel_rows = []
    for d in dates:
        for t_idx, t in enumerate(tickers):
            sig = float(t_idx) + rng.normal(0, 0.05)
            panel_rows.append(
                {
                    "date": pd.Timestamp(d),
                    "ticker": t,
                    "f_good": sig,
                    "f_noise": float(rng.normal()),
                    "target": 0.01 * sig + rng.normal(0, 0.001),
                    "label_available_at": pd.Timestamp(d) + pd.Timedelta(days=2),
                }
            )
    panel = pd.DataFrame(panel_rows).merge(latest_ttm, on="ticker", how="left")
    fit_end = "2025-01-20"

    res1 = run_fit_only_factor_admission(
        panel,
        {"BASE": ["f_good", "f_noise"], "PIT": ["net_profit_ytd_q_ttm"]},
        fit_end=fit_end,
        store_dir=tmp_path,
        experiment_id="v04_exp1",
        min_coverage=0.8,
        min_rank_ic=0.2,
    )
    # Mutate holdout period violently; fit-only selection must remain identical!
    panel_mut = panel.copy()
    ho_mask = panel_mut["date"] > pd.Timestamp(fit_end)
    panel_mut.loc[ho_mask, "f_noise"] = panel_mut.loc[ho_mask, "target"] * 1000.0
    panel_mut.loc[ho_mask, "f_good"] = np.nan

    res2 = run_fit_only_factor_admission(
        panel_mut,
        {"BASE": ["f_good", "f_noise"], "PIT": ["net_profit_ytd_q_ttm"]},
        fit_end=fit_end,
        store_dir=tmp_path,
        experiment_id="v04_exp2",
        min_coverage=0.8,
        min_rank_ic=0.2,
    )
    assert res1["selected_features"] == res2["selected_features"]
    assert "f_good" in res1["selected_features"]
    assert "f_noise" not in res1["selected_features"]
