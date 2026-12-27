"""P07 counterexamples and tests for PIT accounting, factor admission, and multifreq telemetry."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest


def test_p07_pit_interleaved_tickers_permutation_and_future_revision() -> None:
    """Counterexample: interleaved tickers & future revisions must not alter past PIT panels."""
    from research.factor.pit import (
        require_four_consecutive_quarters,
        select_pit_vintage,
        ytd_to_quarter,
    )

    disclosures = pd.DataFrame(
        {
            "ticker": [
                "000001.SZ",
                "000002.SZ",
                "000001.SZ",
                "000002.SZ",
                "000001.SZ",
                "000002.SZ",
                "000001.SZ",
                "000002.SZ",
                "000001.SZ",  # future revision disclosed after decision_date
            ],
            "report_period": [
                "2024-03-31",
                "2024-03-31",
                "2024-06-30",
                "2024-06-30",
                "2024-09-30",
                "2024-09-30",
                "2024-12-31",
                "2024-12-31",
                "2024-12-31",
            ],
            "ann_date": [
                "2024-04-25",
                "2024-04-26",
                "2024-08-20",
                "2024-08-21",
                "2024-10-28",
                "2024-10-29",
                "2025-03-20",
                "2025-03-21",
                "2025-04-15",
            ],
            "net_profit_ytd": [
                100.0,
                50.0,
                220.0,
                110.0,
                350.0,
                180.0,
                500.0,
                260.0,
                9999.0,  # future revision
            ],
            "revision_seq": [0, 0, 0, 0, 0, 0, 0, 0, 1],
        }
    )

    decision = "2025-03-31"
    v_orig = select_pit_vintage(disclosures, decision)
    v_perm = select_pit_vintage(disclosures.sample(frac=1.0, random_state=42), decision)
    pd.testing.assert_frame_equal(v_orig, v_perm)

    # Adding a later revision (2025-04-15) must not change 2025-03-31 vintage
    v_no_future = select_pit_vintage(disclosures.iloc[:-1], decision)
    pd.testing.assert_frame_equal(v_orig, v_no_future)

    q = ytd_to_quarter(v_orig, ["net_profit_ytd"], reset_at_fiscal_year=True)
    # 000001.SZ: Q1=100, Q2=120, Q3=130, Q4=150
    q1 = q.loc[q["ticker"] == "000001.SZ"].sort_values("report_period")
    assert np.allclose(q1["net_profit_ytd_q"].to_numpy(), [100.0, 120.0, 130.0, 150.0])

    ttm = require_four_consecutive_quarters(q, ["net_profit_ytd_q"])
    ttm_01 = ttm.loc[ttm["ticker"] == "000001.SZ"].sort_values("report_period")
    assert np.isnan(ttm_01["net_profit_ytd_q_ttm"].iloc[2])
    assert ttm_01["ttm_status"].iloc[2] == "missing_quarter"
    assert ttm_01["net_profit_ytd_q_ttm"].iloc[3] == pytest.approx(500.0)


def test_p07_missing_quarter_returns_nan_and_resets_at_fiscal_year() -> None:
    """Counterexample: missing Q2 must make Q3 NaN, and new fiscal year Q1 must reset."""
    from research.factor.pit import (
        require_four_consecutive_quarters,
        select_pit_vintage,
        ytd_to_quarter,
    )

    df = pd.DataFrame(
        {
            "ticker": ["000001.SZ"] * 4,
            "report_period": ["2024-03-31", "2024-09-30", "2024-12-31", "2025-03-31"],
            "ann_date": ["2024-04-20", "2024-10-20", "2025-03-20", "2025-04-20"],
            "rev_ytd": [100.0, 320.0, 450.0, 110.0],
        }
    )
    v = select_pit_vintage(df, "2025-05-01")
    q = ytd_to_quarter(v, ["rev_ytd"], reset_at_fiscal_year=True)
    # Q1 2024 = 100, Q3 2024 = NaN (missing Q2), Q4 2024 = 130, Q1 2025 = 110 (reset!)
    assert q["rev_ytd_q"].iloc[0] == pytest.approx(100.0)
    assert np.isnan(q["rev_ytd_q"].iloc[1])
    assert q["quarter_status"].iloc[1] == "missing_prior_quarter"
    assert q["rev_ytd_q"].iloc[2] == pytest.approx(130.0)
    assert q["rev_ytd_q"].iloc[3] == pytest.approx(110.0)

    ttm = require_four_consecutive_quarters(q, ["rev_ytd_q"])
    assert ttm["rev_ytd_q_ttm"].isna().all()


def test_p07_ablate_families_separates_selection_and_records_multifreq(
    tmp_path,
) -> None:
    """Counterexample: fit-only family ablation saves separately from production registry."""
    from research.factor.selection import (
        ablate_families,
        record_multifreq_telemetry,
        save_experiment_selection,
    )

    rng = np.random.default_rng(7)
    dates = pd.bdate_range("2025-01-02", periods=10).date
    rows = []
    for d in dates:
        for i in range(30):
            sig = rng.normal()
            rows.append(
                {
                    "date": d,
                    "ticker": f"{i:06d}.SZ",
                    "good_f": sig,
                    "bad_f": rng.normal(),
                    "sparse_f": np.nan if i % 2 == 0 else sig,
                    "target": 0.02 * sig + rng.normal(0, 0.005),
                }
            )
    panel = pd.DataFrame(rows)
    res = ablate_families(
        panel,
        {"BASE": ["good_f", "bad_f"], "SPARSE": ["sparse_f"]},
        min_coverage=0.8,
        min_rank_ic=0.05,
    )
    assert "good_f" in res["selected_features"]
    assert "bad_f" not in res["selected_features"]
    assert "sparse_f" in res["rejected_features"]

    out_path = save_experiment_selection(tmp_path, "exp_p07", res)
    assert out_path.exists()

    tel = record_multifreq_telemetry(
        source_freq="3s",
        target_freq="1m",
        expected_rows=1000,
        actual_rows=980,
        peak_rss_mb=512.0,
        elapsed_sec=1.25,
        oos_ic_delta=0.008,
        fold_ic_deltas=[0.006, 0.009, 0.009],
    )
    assert tel["coverage"] == pytest.approx(0.98)
    assert tel["admit_multifreq"] is True
