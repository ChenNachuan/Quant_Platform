"""Z02 counterexamples: CorporateAction attribution in build_daily_attribution_records & write_attribution_report."""

from __future__ import annotations

from dataclasses import asdict
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from execution.broker import SimBroker
from execution.ledger import CorporateAction
from ops import reporting as rep_mod
from ops.reporting import build_daily_attribution_records, write_attribution_report
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest
from research.ml.experiment import extract_actual_fills


class _ZeroFee:
    def compute(self, side: object, price: float, shares: int, ticker: str) -> float:
        return 0.0


class _WeightStrategy(BaseCrossStrategy):
    def __init__(self, weights_by_day: dict[date, dict[str, float]]) -> None:
        self._weights = weights_by_day

    @property
    def universe(self) -> list[str]:
        return ["000001.SZ"]

    @property
    def rebalance_freq(self) -> str:
        return "daily"

    def on_rebalance(self, day: date, bars, positions, account) -> dict[str, float]:
        return self._weights.get(day, {})


def _seed_broker(
    bars: pd.DataFrame, *, qty: int = 100, px: float = 100.0, cash: float = 90_000.0
) -> SimBroker:
    broker = SimBroker(
        {
            "initial_cash": cash + qty * px,
            "bars": bars,
            "fee_model": _ZeroFee(),
            "risk": {"max_single_weight": 1.0, "max_total_weight": 1.0},
        }
    )
    if qty > 0:
        broker.account.ledger.update_position("000001.SZ", qty, px, qty * px)
    broker.account.ledger._account.cash = cash
    broker.account.ledger._nav = cash + qty * px
    return broker


def _dummy_factor_frames(dates: list[date]):
    idx = dates[1:]
    n = len(idx)
    weights = pd.DataFrame(
        {"date": idx, "ticker": ["000001.SZ"] * n, "weight": [0.1] * n}
    )
    factor_returns = pd.DataFrame(
        {"date": idx, "factor_name": ["f1"] * n, "factor_return": [0.01] * n}
    )
    factor_exposures = pd.DataFrame(
        {"date": idx, "ticker": ["000001.SZ"] * n, "f1": [1.0] * n}
    )
    return weights, factor_returns, factor_exposures


def _run_and_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    tag: str,
    bars: pd.DataFrame,
    dates: list[date],
    ca_list: list,
    weights_by_day: dict[date, dict[str, float]],
    init_qty: int = 100,
    init_px: float = 100.0,
    init_cash: float = 90_000.0,
    report_ca_list: list | None = None,
) -> tuple[SimBroker, list[dict], str]:
    monkeypatch.setattr(rep_mod, "REPORTS_DIR", tmp_path)
    broker = _seed_broker(bars, qty=init_qty, px=init_px, cash=init_cash)
    bt = CrossSectionalBacktest(broker)
    results = bt.run(
        _WeightStrategy(weights_by_day),
        bars,
        dates,
        corporate_actions=ca_list,
        defer_fills=True,
    )
    fills = extract_actual_fills(results, fee_model=_ZeroFee())
    use_ca = ca_list if report_ca_list is None else report_ca_list
    init_hold = {"000001.SZ": float(init_qty)} if init_qty > 0 else {}
    records = build_daily_attribution_records(
        list(bt.nav_series.index),
        bars,
        fills,
        initial_holdings=init_hold,
        corporate_actions=use_ca,
    )
    bench = pd.Series(
        [1.0 + 0.001 * i for i in range(len(dates))], index=bt.nav_series.index
    )
    p_ret = bt.nav_series.pct_change().dropna().tolist()
    b_ret = bench.pct_change().dropna().tolist()
    if len(p_ret) < 2:
        # Ensure alpha_beta_attribution has >= 2 observations for 2-day tests
        p_ret = [0.0, *p_ret]
        b_ret = [0.0, *b_ret]
    w, fr, fe = _dummy_factor_frames(dates)
    path = write_attribution_report(
        tag,
        "2024Q1",
        p_ret,
        b_ret,
        weights=w,
        factor_returns=fr,
        factor_exposures=fe,
        nav=bt.nav_series,
        benchmark_nav=bench,
        bars=bars,
        fills=fills,
        initial_holdings=init_hold,
        corporate_actions=use_ca,
        raise_on_mismatch=True,
    )
    return broker, records, Path(path).read_text(encoding="utf-8")


def test_z02_1_split_100_at_100_to_50_pnl_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 50.0],
            "close": [100.0, 50.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    ca = CorporateAction(
        action_id="split_2x",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        split_ratio=2.0,
    )
    # Test passing asdict(ca) WITHOUT any extra 'kind' field
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_1",
        bars=bars,
        dates=dates,
        ca_list=[ca],
        report_ca_list=[asdict(ca)],
        weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.1}},
    )
    assert broker.account.ledger.nav == pytest.approx(100_000.0)
    assert records[0]["holdings_pnl"] == pytest.approx(0.0)
    assert "verified | True" in text


def test_z02_2_split_100_at_100_to_51_pnl_200(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 50.0],
            "close": [100.0, 51.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    ca = CorporateAction(
        action_id="split_2x",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        split_ratio=2.0,
    )
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_2",
        bars=bars,
        dates=dates,
        ca_list=[ca],
        weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.1}},
    )
    assert broker.account.ledger.nav == pytest.approx(100_200.0)
    assert records[0]["holdings_pnl"] == pytest.approx(200.0)
    assert "verified | True" in text


def test_z02_3_dividend_1_per_share_price_100_to_99_pnl_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 99.0],
            "close": [100.0, 99.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    ca = CorporateAction(
        action_id="div_1",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 3),
        cash_dividend_per_share=1.0,
    )
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_3",
        bars=bars,
        dates=dates,
        ca_list=[ca],
        weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.1}},
    )
    assert broker.account.ledger.nav == pytest.approx(100_000.0)
    assert records[0]["holdings_pnl"] == pytest.approx(-100.0)
    assert records[0]["ca_cash"] == pytest.approx(100.0)
    assert "verified | True" in text


def test_z02_4_and_6_sell_on_ex_date_keeps_dividend_and_payout_not_double_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 3,
            "open": [100.0, 95.0, 95.0],
            "close": [100.0, 95.0, 95.0],
            "volume": [1_000_000.0] * 3,
        }
    )
    ca = CorporateAction(
        action_id="div_5",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 4),
        cash_dividend_per_share=5.0,
    )
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_4_6",
        bars=bars,
        dates=dates,
        ca_list=[ca],
        weights_by_day={date(2024, 1, 2): {}, date(2024, 1, 3): {}},
    )
    assert broker.account.ledger.nav == pytest.approx(100_000.0)
    assert records[0]["ca_cash"] == pytest.approx(500.0)
    assert records[1]["ca_cash"] == pytest.approx(
        0.0
    )  # payout_date MUST NOT double count
    assert "verified | True" in text


def test_z02_5_buy_on_ex_date_gets_no_dividend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 95.0],
            "close": [100.0, 95.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    ca = CorporateAction(
        action_id="div_5",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 3),
        cash_dividend_per_share=5.0,
    )
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_5",
        bars=bars,
        dates=dates,
        ca_list=[ca],
        weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.1}},
        init_qty=0,
        init_cash=100_000.0,
    )
    assert records[0]["ca_cash"] == pytest.approx(0.0)
    assert broker.account.ledger.nav == pytest.approx(100_000.0)
    assert "verified | True" in text


def test_z02_7_split_combined_with_trade_on_ex_date(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 50.0],
            "close": [100.0, 52.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    ca = CorporateAction(
        action_id="split_2x",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        split_ratio=2.0,
    )
    # Start 100 @ 100, target 20% -> 1-for-2 split (200 @ 50) + BUY 200 @ 50, close 52 -> +800 PnL
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_7",
        bars=bars,
        dates=dates,
        ca_list=[ca],
        weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.2}},
    )
    assert broker.account.ledger.nav == pytest.approx(100_800.0)
    assert records[0]["holdings_pnl"] == pytest.approx(400.0)
    assert records[0]["trade_pnl"] == pytest.approx(400.0)
    assert "verified | True" in text


def test_z02_8_duplicate_action_id_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 50.0],
            "close": [100.0, 50.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    ca = CorporateAction(
        action_id="split_2x",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        split_ratio=2.0,
    )
    broker, records, text = _run_and_report(
        tmp_path,
        monkeypatch,
        tag="z02_8",
        bars=bars,
        dates=dates,
        ca_list=[ca, ca],
        weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.1}},
    )
    assert records[0]["holdings_pnl"] == pytest.approx(0.0)
    assert "verified | True" in text


def test_z02_9_tampered_ca_dividend_fails_reconciliation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dates = [date(2024, 1, 2), date(2024, 1, 3)]
    bars = pd.DataFrame(
        {
            "date": dates,
            "ticker": ["000001.SZ"] * 2,
            "open": [100.0, 99.0],
            "close": [100.0, 99.0],
            "volume": [1_000_000.0] * 2,
        }
    )
    real_ca = CorporateAction(
        action_id="div_1",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 3),
        cash_dividend_per_share=1.0,
    )
    bad_ca = CorporateAction(
        action_id="div_1",
        ticker="000001.SZ",
        record_date=date(2024, 1, 2),
        ex_date=date(2024, 1, 3),
        payout_date=date(2024, 1, 3),
        cash_dividend_per_share=2.0,  # tampered!
    )
    with pytest.raises(ValueError, match="mismatch"):
        _run_and_report(
            tmp_path,
            monkeypatch,
            tag="z02_9",
            bars=bars,
            dates=dates,
            ca_list=[real_ca],
            report_ca_list=[bad_ca],
            weights_by_day={date(2024, 1, 2): {"000001.SZ": 0.1}},
        )
