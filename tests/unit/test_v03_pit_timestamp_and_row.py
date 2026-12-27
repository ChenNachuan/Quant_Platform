"""V03 counterexamples and tests for PIT timestamp precision and whole-row vintage selection."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from research.factor.pit import select_pit_vintage


def test_v03_intraday_timestamp_and_no_cross_revision_column_splicing() -> None:
    """Counterexample: 08:00 rev1 (10, 100) vs 18:00 rev2 (NaN, 200) must not leak or splice."""
    disclosures = pd.DataFrame(
        {
            "ticker": ["000001.SZ", "000001.SZ"],
            "report_period": ["2024-12-31", "2024-12-31"],
            "ann_date": ["2025-03-20 08:00:00", "2025-03-20 18:00:00"],
            "profit": [10.0, np.nan],
            "sales": [100.0, 200.0],
            "revision_seq": [1, 2],
        }
    )

    # At 10:00, only rev 1 is available (must NOT normalize away 18:00!)
    v10 = select_pit_vintage(disclosures, "2025-03-20 10:00:00")
    assert len(v10) == 1
    assert v10["profit"].iloc[0] == pytest.approx(10.0)
    assert v10["sales"].iloc[0] == pytest.approx(100.0)
    assert v10["revision_seq"].iloc[0] == 1

    # At 20:00, rev 2 is selected as a WHOLE ROW (profit must remain NaN, NOT 10.0!)
    v20 = select_pit_vintage(disclosures, "2025-03-20 20:00:00")
    assert len(v20) == 1
    assert np.isnan(v20["profit"].iloc[0])
    assert v20["sales"].iloc[0] == pytest.approx(200.0)
    assert v20["revision_seq"].iloc[0] == 2

    # Permutation invariance
    v20_perm = select_pit_vintage(
        disclosures.sample(frac=1.0, random_state=42), "2025-03-20 20:00:00"
    )
    pd.testing.assert_frame_equal(v20, v20_perm)


def test_v03_same_version_conflict_and_missing_fields_fail_fast() -> None:
    """Counterexample: conflicting same-timestamp/same-revision or missing columns must fail."""
    conflict_df = pd.DataFrame(
        {
            "ticker": ["000001.SZ", "000001.SZ"],
            "report_period": ["2024-12-31", "2024-12-31"],
            "ann_date": ["2025-03-20 08:00:00", "2025-03-20 08:00:00"],
            "profit": [10.0, 99.0],
            "revision_seq": [1, 1],
        }
    )
    with pytest.raises(ValueError, match="conflict"):
        select_pit_vintage(conflict_df, "2025-03-20 10:00:00")

    missing_col_df = pd.DataFrame(
        {"ticker": ["000001.SZ"], "report_period": ["2024-12-31"]}
    )
    with pytest.raises(ValueError, match="missing"):
        select_pit_vintage(missing_col_df, "2025-03-20")


def test_v03_date_only_precision_still_works() -> None:
    """Date-only strings (no time component) are inclusive at end of day / exact date."""
    df = pd.DataFrame(
        {
            "ticker": ["000001.SZ", "000001.SZ"],
            "report_period": ["2024-12-31", "2024-12-31"],
            "ann_date": ["2025-03-20", "2025-03-21"],
            "profit": [10.0, 20.0],
        }
    )
    v = select_pit_vintage(df, "2025-03-20")
    assert len(v) == 1
    assert v["profit"].iloc[0] == pytest.approx(10.0)
