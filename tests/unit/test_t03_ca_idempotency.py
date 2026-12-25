"""T03 counterexamples & regression tests: unified corporate action idempotency
and conflict detection across ledger and pending orders.
"""

from __future__ import annotations

import pytest

from execution.ledger import CorporateAction
from research.cross_sectional_backtest import CrossSectionalBacktest
from tests.unit.test_s04_ca_order_sync import (
    _WeightStrategy,
    _seed_broker,
    _two_day_split_bars,
)


def test_t03_duplicate_ca_in_list_is_idempotent_for_target_weight() -> None:
    """corporate_actions=[ca, ca] must produce 400 shares (not 600) for 20% target."""
    bars, dates, ca = _two_day_split_bars()
    broker = _seed_broker(bars)
    strategy = _WeightStrategy({dates[0]: {"000001.SZ": 0.20}})

    bt = CrossSectionalBacktest(broker)
    bt.run(strategy, bars, dates, corporate_actions=[ca, ca], defer_fills=True)

    assert broker.account.ledger.positions["000001.SZ"].quantity == 400
    assert bt.nav_series.iloc[-1] == pytest.approx(100_000.0)


def test_t03_conflicting_same_action_id_fails_fast() -> None:
    """Same action_id with differing payload must fail fast with ValueError."""
    bars, dates, ca = _two_day_split_bars()
    ca_conflict = CorporateAction(
        action_id=ca.action_id,
        ticker=ca.ticker,
        record_date=ca.record_date,
        ex_date=ca.ex_date,
        payout_date=ca.payout_date,
        cash_dividend_per_share=ca.cash_dividend_per_share,
        split_ratio=3.0,
    )
    broker = _seed_broker(bars)
    strategy = _WeightStrategy({dates[0]: {"000001.SZ": 0.20}})

    bt = CrossSectionalBacktest(broker)
    with pytest.raises(ValueError, match="Conflicting CorporateAction"):
        bt.run(
            strategy,
            bars,
            dates,
            corporate_actions=[ca, ca_conflict],
            defer_fills=True,
        )


def test_t03_distinct_action_ids_same_day_both_apply() -> None:
    """Distinct action_ids on the same ticker and ex_date must not be deduplicated."""
    bars, dates, ca = _two_day_split_bars()
    # Adjust bars for total 4x split (2.0 * 2.0) -> close/open 25.0 on ex_date
    bars_4x = bars.copy()
    bars_4x.loc[bars_4x["date"].dt.date == dates[1], ["open", "close"]] = 25.0

    ca2 = CorporateAction(
        action_id="split_extra",
        ticker=ca.ticker,
        record_date=ca.record_date,
        ex_date=ca.ex_date,
        payout_date=ca.payout_date,
        cash_dividend_per_share=0.0,
        split_ratio=2.0,
    )
    broker = _seed_broker(bars_4x)
    strategy = _WeightStrategy({dates[0]: {"000001.SZ": 0.20}})

    bt = CrossSectionalBacktest(broker)
    bt.run(strategy, bars_4x, dates, corporate_actions=[ca, ca2], defer_fills=True)

    # Initial 100 -> 400 after 2x*2x; 100 shares order -> 400 shares order -> 800 total (20% of 100k @ 25)
    assert broker.account.ledger.positions["000001.SZ"].quantity == 800
    assert bt.nav_series.iloc[-1] == pytest.approx(100_000.0)


def test_t03_fixed_shares_contract_preserved_with_duplicate_ca() -> None:
    """fixed_shares pending orders must not be split-adjusted even with duplicate CAs."""
    bars, dates, ca = _two_day_split_bars()
    broker = _seed_broker(bars)
    bt = CrossSectionalBacktest(broker)

    pending = [
        {
            "ticker": "000001.SZ",
            "direction": "BUY",
            "shares": 100,
            "order_basis": "fixed_shares",
        }
    ]
    synced = bt._adjust_pending_orders_for_corporate_actions(
        pending, [ca, ca], day=dates[1]
    )
    assert synced[0]["shares"] == 100
