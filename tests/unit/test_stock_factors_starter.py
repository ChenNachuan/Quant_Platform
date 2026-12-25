"""Unit tests for the starter A-share stock factor set."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from factor_library.stock import (
    AmihudDaily,
    AmihudIntraday,
    BP,
    ClosePosition,
    CloseVsVwap,
    EP,
    IntradayMomentum,
    LnMarketCap,
    Momentum20D,
    Momentum60D,
    OFI,
    ROE,
    RealizedSkew,
    RealizedVol,
    Reversal5D,
    TradeImbalance,
    Turnover20D,
    Volatility20D,
    VolumeRatio,
)


def _minute_bars() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ticker": ["BBB", "AAA", "AAA", "AAA", "AAA", "AAA"],
            "trade_date": ["2024-01-02"] * 6,
            "datetime": [
                "2024-01-02 09:30:00",
                "2024-01-02 09:30:00",
                "2024-01-02 10:00:00",
                "2024-01-02 11:00:00",
                "2024-01-02 14:30:00",
                "2024-01-02 15:00:00",
            ],
            "open": [10, 10, 11, 12, 12, 14],
            "high": [10, 10, 11, 12, 14, 14],
            "low": [10, 10, 11, 12, 12, 14],
            "close": [10, 10, 11, 12, 13, 14],
            "volume": [0, 10, 10, 10, 10, 10],
            "amount": [0, 100, 110, 120, 130, 140],
        }
    )


def _daily_bars(days: int = 65) -> pd.DataFrame:
    dates = pd.date_range("2024-01-01", periods=days, freq="B")
    close = np.arange(10, 10 + days, dtype="float64")
    return pd.DataFrame(
        {
            "date": dates,
            "ticker": ["AAA"] * days,
            "close": close,
            "adjfactor": np.ones(days),
            "volume": np.arange(100, 100 + days, dtype="float64"),
            "amount": np.arange(1_000, 1_000 + days, dtype="float64"),
            "turnover": np.arange(days, dtype="float64") / 100,
        }
    )


@pytest.mark.parametrize(
    ("factor_cls", "expected"),
    [
        (ClosePosition, 1.0),
        (CloseVsVwap, 14 / 12 - 1),
        (
            RealizedVol,
            np.sqrt(
                sum(
                    np.diff([10, 11, 12, 13, 14]) ** 2 / np.array([10, 11, 12, 13]) ** 2
                )
            ),
        ),
        (
            AmihudIntraday,
            np.mean(
                np.abs(np.diff([10, 11, 12, 13, 14]) / np.array([10, 11, 12, 13]))
                / np.array([110, 120, 130, 140])
            ),
        ),
    ],
)
def test_intraday_factors_values_and_trade_date_normalization(factor_cls, expected):
    out = factor_cls().compute({"cn_stock_bars_minute": _minute_bars()})
    assert list(out.columns) == ["date", "ticker", factor_cls.name]
    assert list(out["ticker"]) == ["AAA", "BBB"]
    assert out.loc[out["ticker"].eq("AAA"), factor_cls.name].iloc[0] == pytest.approx(
        expected
    )
    assert pd.isna(out.loc[out["ticker"].eq("BBB"), factor_cls.name].iloc[0])


def test_realized_skew_and_intraday_momentum():
    bars = _minute_bars()
    skew = RealizedSkew().compute({"cn_stock_bars_minute": bars})
    returns = np.diff([10, 11, 12, 13, 14]) / np.array([10, 11, 12, 13])
    centered = returns - returns.mean()
    expected_skew = np.mean(centered**3) / np.mean(centered**2) ** 1.5
    assert skew.loc[skew.ticker.eq("AAA"), "realized_skew"].iloc[0] == pytest.approx(
        expected_skew
    )

    momentum = IntradayMomentum().compute({"cn_stock_bars_minute": bars})
    # Opening return: 11 / 10 - 1; late-session return: 14 / 13 - 1.
    assert momentum.loc[momentum.ticker.eq("AAA"), "intraday_momentum"].iloc[
        0
    ] == pytest.approx(14 / 13 - 11 / 10)
    assert pd.isna(momentum.loc[momentum.ticker.eq("BBB"), "intraday_momentum"].iloc[0])


def test_intraday_zero_denominators_and_no_lookahead():
    bars = _minute_bars()
    flat = bars.loc[bars.ticker.eq("BBB")].copy()
    flat["volume"] = 0
    flat["amount"] = 0
    assert pd.isna(ClosePosition().compute({"cn_stock_bars_minute": flat}).iloc[0, 2])
    assert pd.isna(CloseVsVwap().compute({"cn_stock_bars_minute": flat}).iloc[0, 2])

    before = RealizedVol().compute({"cn_stock_bars_minute": bars})
    changed = bars.copy()
    changed.loc[changed.datetime.eq("2024-01-02 15:00:00"), "close"] = 1_000
    after = RealizedVol().compute({"cn_stock_bars_minute": changed})
    # An unrelated ticker is never affected by another ticker's future bar.
    assert pd.isna(before.loc[before.ticker.eq("BBB"), "realized_vol"].iloc[0])
    assert pd.isna(after.loc[after.ticker.eq("BBB"), "realized_vol"].iloc[0])


def test_orderflow_factors_cont_formula_hours_and_edge_cases():
    ns = 1_000_000
    snapshots = pd.DataFrame(
        {
            "ticker": ["AAA"] * 4 + ["BBB"],
            "trade_date": ["2024-01-02"] * 5,
            "timestamp": [
                92_959_000 * ns,
                93_000_000 * ns,
                93_001_000 * ns,
                145_800_000 * ns,
                93_000_000 * ns,
            ],
            "bid_price_1": [10, 10, 11, 11, 10],
            "bid_volume_1": [100, 120, 130, 100, 50],
            "ask_price_1": [11, 11, 11, 12, 11],
            "ask_volume_1": [100, 90, 80, 90, 50],
        }
    )
    out = OFI().compute({"cn_stock_orderflow_snapshots": snapshots})
    # At 09:30: 120 - 100 - 90 + 100 = 30; at 09:30:01: 130 - 80 + 90 = 140.
    assert out.loc[out.ticker.eq("AAA"), "ofi_daily"].iloc[0] == pytest.approx(170)
    assert pd.isna(out.loc[out.ticker.eq("BBB"), "ofi_daily"].iloc[0])

    trades = pd.DataFrame(
        {
            "ticker": ["AAA", "AAA", "AAA", "BBB"],
            "trade_date": ["2024-01-02"] * 4,
            "exchange_trade_key": ["1", "2", "3", "4"],
            "timestamp": [1, 2, 3, 4],
            "price": [100_000, 100_000, 100_000, 100_000],
            "volume": [10, 5, 20, 0],
            "aggressor_side": [1, -1, 0, 0],
        }
    )
    imbalance = TradeImbalance().compute({"cn_stock_orderflow_trades": trades})
    assert imbalance.loc[imbalance.ticker.eq("AAA"), "trade_imbalance_daily"].iloc[
        0
    ] == pytest.approx(5 / 35)
    assert pd.isna(
        imbalance.loc[imbalance.ticker.eq("BBB"), "trade_imbalance_daily"].iloc[0]
    )


@pytest.mark.parametrize(
    ("factor_cls", "row", "expected"),
    [
        (Reversal5D, 5, -(15 / 10 - 1)),
        (Momentum60D, 60, 70 / 10 - 1),
        (
            Volatility20D,
            20,
            np.std(np.diff(np.arange(10, 31)) / np.arange(10, 30), ddof=1),
        ),
        (Turnover20D, 19, np.mean(np.arange(20) / 100)),
        (
            AmihudDaily,
            20,
            np.mean(
                np.abs(np.diff(np.arange(10, 31)) / np.arange(10, 30))
                / np.arange(1_001, 1_021)
            ),
        ),
        (VolumeRatio, 20, 120 / np.mean(np.arange(100, 120))),
    ],
)
def test_daily_price_volume_factors(factor_cls, row, expected):
    out = factor_cls().compute({"cn_stock_bars_daily": _daily_bars()})
    assert out.iloc[row][factor_cls.name] == pytest.approx(expected)
    assert out.iloc[0][factor_cls.name] != out.iloc[0][factor_cls.name]


def test_daily_factors_use_adjusted_price_and_are_not_lookahead():
    bars = _daily_bars()
    # A split-like raw-price drop is neutralized by the contemporaneous adjfactor.
    bars.loc[5:, "close"] /= 2
    bars.loc[5:, "adjfactor"] *= 2
    reversal = Reversal5D().compute({"cn_stock_bars_daily": bars})
    assert reversal.iloc[5]["reversal_5d"] == pytest.approx(-(15 / 10 - 1))

    before = Momentum60D().compute({"cn_stock_bars_daily": _daily_bars()})
    changed = _daily_bars()
    changed.loc[64, "close"] = 100_000
    after = Momentum60D().compute({"cn_stock_bars_daily": changed})
    pd.testing.assert_series_equal(
        before.loc[:63, "momentum_60d"],
        after.loc[:63, "momentum_60d"],
        check_names=False,
    )


def test_daily_zero_amount_and_volume_produce_nan_not_infinity():
    bars = _daily_bars()
    bars.loc[1, "amount"] = 0
    bars.loc[:19, "volume"] = 0
    assert pd.isna(AmihudDaily().compute({"cn_stock_bars_daily": bars}).iloc[20, 2])
    assert pd.isna(VolumeRatio().compute({"cn_stock_bars_daily": bars}).iloc[20, 2])


def test_fundamental_factors_and_roe_fallback():
    fundamental = pd.DataFrame(
        {
            "trade_date": ["2024-01-02"] * 4,
            "ticker": ["DDD", "AAA", "BBB", "CCC"],
            "pe_ttm": [10.0, 20.0, 0.0, -2.0],
            "pb": [2.0, 4.0, 0.0, -1.0],
            "total_market_cap": [100.0, 1_000.0, 0.0, -1.0],
        }
    )
    data = {"cn_stock_fundamental": fundamental}
    assert EP().compute(data).loc[lambda f: f.ticker.eq("AAA"), "ep_ttm"].iloc[
        0
    ] == pytest.approx(0.05)
    assert BP().compute(data).loc[lambda f: f.ticker.eq("AAA"), "bp_ratio"].iloc[
        0
    ] == pytest.approx(0.25)
    assert LnMarketCap().compute(data).loc[
        lambda f: f.ticker.eq("AAA"), "ln_market_cap"
    ].iloc[0] == pytest.approx(np.log(1_000))
    fallback = ROE().compute(data)
    assert fallback.loc[fallback.ticker.eq("AAA"), "roe_implied"].iloc[
        0
    ] == pytest.approx(0.2)
    assert fallback.loc[fallback.ticker.eq("BBB"), "roe_implied"].isna().all()

    fundamental["roe"] = [0.1, 0.3, np.nan, 0.4]
    reported = ROE().compute({"cn_stock_fundamental": fundamental})
    assert reported.loc[reported.ticker.eq("AAA"), "roe_implied"].iloc[
        0
    ] == pytest.approx(0.3)
    assert reported.loc[reported.ticker.eq("BBB"), "roe_implied"].isna().all()


@pytest.mark.parametrize(
    ("factor", "dependency"),
    [
        (ClosePosition(), "cn_stock_bars_minute"),
        (CloseVsVwap(), "cn_stock_bars_minute"),
        (RealizedVol(), "cn_stock_bars_minute"),
        (RealizedSkew(), "cn_stock_bars_minute"),
        (IntradayMomentum(), "cn_stock_bars_minute"),
        (AmihudIntraday(), "cn_stock_bars_minute"),
        (OFI(), "cn_stock_orderflow_snapshots"),
        (TradeImbalance(), "cn_stock_orderflow_trades"),
        (Reversal5D(), "cn_stock_bars_daily"),
        (Momentum60D(), "cn_stock_bars_daily"),
        (Volatility20D(), "cn_stock_bars_daily"),
        (Turnover20D(), "cn_stock_bars_daily"),
        (AmihudDaily(), "cn_stock_bars_daily"),
        (VolumeRatio(), "cn_stock_bars_daily"),
        (EP(), "cn_stock_fundamental"),
        (BP(), "cn_stock_fundamental"),
        (LnMarketCap(), "cn_stock_fundamental"),
        (ROE(), "cn_stock_fundamental"),
        (Momentum20D(), "cn_stock_bars_daily"),
    ],
)
def test_all_stock_factors_return_contract_for_empty_input(factor, dependency):
    out = factor.compute({dependency: pd.DataFrame()})
    assert list(out.columns) == ["date", "ticker", factor.name]
    assert out.empty
    assert factor.depends_on() == [dependency]
