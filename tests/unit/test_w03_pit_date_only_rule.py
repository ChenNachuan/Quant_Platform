"""W03 counterexamples: date-only ann_date must NOT be visible at same-day 09:30."""

from __future__ import annotations

import pandas as pd
import pytest

from research.factor.pit import select_pit_vintage


def test_w03_date_only_ann_date_not_visible_at_same_day_open() -> None:
    """Counterexample: ann_date='2025-03-20' must NOT be visible at '2025-03-20 09:30:00'."""
    df = pd.DataFrame(
        {
            "ticker": ["000001.SZ"],
            "report_period": ["2024-12-31"],
            "ann_date": ["2025-03-20"],
            "profit": [100.0],
        }
    )
    # Same-day 09:30 must NOT see date-only announcement (conservative EOD rule)
    v_open = select_pit_vintage(df, "2025-03-20 09:30:00")
    assert v_open.empty

    # Next day 09:30 (Friday -> Monday or Thu -> Fri) MUST see it
    v_next = select_pit_vintage(df, "2025-03-21 09:30:00")
    assert len(v_next) == 1
    assert v_next["profit"].iloc[0] == pytest.approx(100.0)


def test_w03_friday_and_holiday_boundary_and_date_only_decision() -> None:
    """Friday date-only announcement is invisible Friday 09:30, visible Monday 09:30."""
    df = pd.DataFrame(
        {
            "ticker": ["000001.SZ"],
            "report_period": ["2024-12-31"],
            "ann_date": ["2025-03-21"],  # Friday
            "profit": [200.0],
        }
    )
    assert select_pit_vintage(df, "2025-03-21 09:30:00").empty
    v_mon = select_pit_vintage(df, "2025-03-24 09:30:00")
    assert len(v_mon) == 1
    assert v_mon["profit"].iloc[0] == pytest.approx(200.0)
    # Date-only EOD decision sees date-only ann_date of same date
    v_eod = select_pit_vintage(df, "2025-03-21")
    assert len(v_eod) == 1
    assert v_eod["profit"].iloc[0] == pytest.approx(200.0)
