"""Z01-A counterexamples: T+1 buy budget must match actual execution price and effective FeeModel."""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest


class _RotateAtoB(BaseCrossStrategy):
    rebalance_freq = "daily"
    universe = ["A", "B"]

    def on_rebalance(self, _d, _bars, _pos, _acct):
        return {"B": 1.0}


def _make_broker(bars: pd.DataFrame) -> SimBroker:
    broker = SimBroker(
        {
            "initial_cash": 50_000.0,
            "bars": bars,
            "fee_model": FeeModel(),
            "risk": {
                "max_single_weight": 1.0,
                "max_total_weight": 1.0,
                "max_turnover": 3.0,
            },
        }
    )
    broker.account.ledger.update_position("A", 5000, 10.0, 50_000.0)
    broker.account.ledger._account.cash = 0.0
    broker.account.ledger._nav = 50_000.0
    return broker


def _two_day_bars(b_open_d2: float) -> tuple[list[date], pd.DataFrame]:
    d1, d2 = date(2024, 1, 2), date(2024, 1, 3)
    bars = pd.DataFrame(
        [
            {
                "date": d1,
                "ticker": "A",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000.0,
            },
            {
                "date": d1,
                "ticker": "B",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000.0,
            },
            {
                "date": d2,
                "ticker": "A",
                "open": 10.0,
                "close": 10.0,
                "volume": 1_000_000.0,
            },
            {
                "date": d2,
                "ticker": "B",
                "open": b_open_d2,
                "close": b_open_d2,
                "volume": 1_000_000.0,
            },
        ]
    )
    return [d1, d2], bars


def test_z01a_gap_up_1050_trims_buy_to_4700_and_fills() -> None:
    dates, bars = _two_day_bars(10.50)
    broker = _make_broker(bars)
    bt = CrossSectionalBacktest(broker)
    results = bt.run(_RotateAtoB(), bars, dates, defer_fills=True, recheck_cash=True)

    b_pos = broker.get_holdings().get("B", 0)
    assert b_pos == 4700, (
        f"expected B=4700 shares, got {b_pos}, cash={broker.get_cash()}"
    )
    assert broker.get_cash() == pytest.approx(499.819, abs=0.01)

    buy_fills = [
        f for f in results[0]["fills"] if f["side"] == "BUY" and f["ticker"] == "B"
    ]
    assert len(buy_fills) == 1
    assert buy_fills[0]["status"] == "FILLED"
    assert buy_fills[0]["fill_price"] == pytest.approx(10.50)
    # Original decision price retained for traceability
    assert buy_fills[0]["limit_price"] == pytest.approx(10.00)


def test_z01a_flat_open_and_gap_down_fill_cleanly() -> None:
    # Flat open 10.00 -> cash after selling A = 49912 -> 4900 shares of B (cost < 49912)
    dates, bars_flat = _two_day_bars(10.00)
    broker_flat = _make_broker(bars_flat)
    bt_flat = CrossSectionalBacktest(broker_flat)
    bt_flat.run(_RotateAtoB(), bars_flat, dates, defer_fills=True, recheck_cash=True)
    assert broker_flat.get_holdings().get("B", 0) == 4900
    assert broker_flat.get_cash() >= 0.0

    # Gap down 9.50 -> 5000 shares planned at 10.00 fits comfortably
    dates, bars_down = _two_day_bars(9.50)
    broker_down = _make_broker(bars_down)
    bt_down = CrossSectionalBacktest(broker_down)
    bt_down.run(_RotateAtoB(), bars_down, dates, defer_fills=True, recheck_cash=True)
    assert broker_down.get_holdings().get("B", 0) == 5000
    assert broker_down.get_cash() >= 0.0
