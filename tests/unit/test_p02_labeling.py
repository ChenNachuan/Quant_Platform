"""P02 counterexample tests: calendar-aligned forward-open labeling and availability."""

from __future__ import annotations

import pandas as pd
import pytest

from research.labeling import forward_open_return


def test_suspended_day_must_not_shift_to_next_available_bar() -> None:
    """Monday decision, Tuesday suspended (missing bar), Wed/Thu have bars -> NaN, NOT Wed->Thu."""
    calendar = pd.to_datetime(["2024-01-08", "2024-01-09", "2024-01-10", "2024-01-11"])
    bars = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-08", "2024-01-10", "2024-01-11"]),
            "ticker": ["000001.SZ"] * 3,
            "open": [10.0, 12.0, 15.0],
            "adjfactor": [1.0, 1.0, 1.0],
        }
    )
    out = forward_open_return(bars, horizon=1, calendar=calendar)
    # Monday's entry is Tuesday (2024-01-09), which is missing -> must be NaN, NOT 15/12 - 1!
    assert pd.isna(out.iloc[0])


def test_holiday_calendar_advances_across_weekend_and_holiday() -> None:
    # Friday 2024-02-02 -> next trading days are 2024-02-05 (entry) and 2024-02-19 (exit after CNY)
    calendar = pd.to_datetime(["2024-02-02", "2024-02-05", "2024-02-19"])
    bars = pd.DataFrame(
        {
            "date": calendar,
            "ticker": ["000001.SZ"] * 3,
            "open": [10.0, 10.0, 11.0],
            "adjfactor": [1.0, 1.0, 1.0],
        }
    )
    from research.labeling import build_forward_open_labels

    labels = build_forward_open_labels(bars, horizon=1, calendar=calendar)
    row0 = labels.iloc[0]
    assert row0["decision_time"] == pd.Timestamp("2024-02-02")
    assert row0["entry_time"] == pd.Timestamp("2024-02-05")
    assert row0["label_end_time"] == pd.Timestamp("2024-02-19")
    assert row0["label_available_at"] == pd.Timestamp("2024-02-19")
    assert row0["label_status"] == "ok"
    assert row0["target"] == pytest.approx(0.10)


def test_ex_dividend_delisting_zero_price_and_tail_status() -> None:
    from research.labeling import build_forward_open_labels

    calendar = pd.to_datetime(
        ["2024-03-01", "2024-03-04", "2024-03-05", "2024-03-06", "2024-03-07"]
    )
    bars = pd.DataFrame(
        {
            "date": [
                calendar[0],
                calendar[1],
                calendar[2],
                calendar[3],
                calendar[4],
                calendar[0],
                calendar[1],
                calendar[2],
            ],
            "ticker": ["000001.SZ"] * 5 + ["000002.SZ"] * 3,
            # 000001.SZ has ex-dividend on 03-05 (raw open 10->5, adjfactor 1->2 => flat 0% return)
            # and zero price on 03-06 -> 03-04 decision has invalid_exit_price
            "open": [10.0, 10.0, 5.0, 0.0, 5.5, 8.0, 8.0, 8.0],
            "adjfactor": [1.0, 1.0, 2.0, 2.0, 2.0, 1.0, 1.0, 1.0],
        }
    )
    labels = build_forward_open_labels(bars, horizon=1, calendar=calendar)

    # 000001.SZ on 03-01: entry 03-04 (10*1), exit 03-05 (5*2=10) -> 0.0
    assert labels.iloc[0]["label_status"] == "ok"
    assert labels.iloc[0]["target"] == pytest.approx(0.0)
    # 000001.SZ on 03-04: entry 03-05 (10), exit 03-06 (open=0.0) -> invalid_exit_price
    assert labels.iloc[1]["label_status"] == "invalid_exit_price"
    assert pd.isna(labels.iloc[1]["target"])
    # 000001.SZ tail two days (03-06, 03-07) -> tail_beyond_calendar
    assert labels.iloc[3]["label_status"] == "tail_beyond_calendar"
    assert labels.iloc[4]["label_status"] == "tail_beyond_calendar"
    # 000002.SZ delisted/missing after 03-05: 03-04 decision has missing_exit_bar
    assert labels.iloc[6]["label_status"] == "missing_exit_bar"
    assert pd.isna(labels.iloc[6]["target"])
