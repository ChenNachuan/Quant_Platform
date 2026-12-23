"""P01 counterexample tests: complete decoupling of prediction samples and future labels."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from research.ml.transalpha import (
    CrossSectionalSequenceDataset,
    TransAlphaConfig,
    TransAlphaModel,
)
from strategies.stock.transalpha.train import (
    train_lightgbm_baseline,
    train_transalpha,
)


def _make_panel(n_days: int = 16, n_tickers: int = 8, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2024-01-02", periods=n_days, freq="B")
    rows = []
    for d in dates:
        for i in range(n_tickers):
            f1 = float(rng.normal())
            f2 = float(rng.normal())
            target = 0.02 * f1 - 0.01 * f2 + float(rng.normal(0.0, 0.005))
            rows.append((d, f"{i + 1:06d}.SZ", f1, f2, target))
    return pd.DataFrame(rows, columns=["date", "ticker", "f1", "f2", "target"])


def test_cross_sectional_dataset_without_target_matches_with_target() -> None:
    panel = _make_panel(n_days=8, n_tickers=5)
    ds_with = CrossSectionalSequenceDataset(
        panel, ["f1", "f2"], target_col="target", seq_len=3
    )
    panel_no_target = panel.drop(columns=["target"])
    ds_without = CrossSectionalSequenceDataset(
        panel_no_target, ["f1", "f2"], target_col=None, seq_len=3
    )
    assert ds_without.dates == ds_with.dates
    assert ds_without.tickers_per_date == ds_with.tickers_per_date
    for i in range(len(ds_with)):
        x_with, _ = ds_with[i]
        x_without, _ = ds_without[i]
        np.testing.assert_allclose(x_without.numpy(), x_with.numpy(), atol=1e-6)


def test_lightgbm_prediction_independent_of_future_labels() -> None:
    panel = _make_panel(n_days=15, n_tickers=8)
    train_end = panel["date"].unique()[9]

    base = train_lightgbm_baseline(
        panel, ["f1", "f2"], train_end=train_end, params={"n_estimators": 10}
    )

    # 1) Null out all OOS targets (including tail 2 days)
    p_nan = panel.copy()
    p_nan.loc[p_nan["date"] > train_end, "target"] = np.nan
    res_nan = train_lightgbm_baseline(
        p_nan, ["f1", "f2"], train_end=train_end, params={"n_estimators": 10}
    )

    # 2) Shuffle OOS targets
    p_shuf = panel.copy()
    oos_mask = p_shuf["date"] > train_end
    p_shuf.loc[oos_mask, "target"] = (
        p_shuf.loc[oos_mask, "target"].sample(frac=1.0, random_state=99).to_numpy()
    )
    res_shuf = train_lightgbm_baseline(
        p_shuf, ["f1", "f2"], train_end=train_end, params={"n_estimators": 10}
    )

    for other in (res_nan, res_shuf):
        assert list(other["date"]) == list(base["date"])
        assert list(other["ticker"]) == list(base["ticker"])
        np.testing.assert_allclose(
            other["score"].to_numpy(), base["score"].to_numpy(), atol=1e-6
        )


def test_transalpha_prediction_independent_of_future_labels() -> None:
    panel = _make_panel(n_days=16, n_tickers=8)
    train_end = panel["date"].unique()[10]

    kwargs = dict(
        train_end=train_end,
        seq_len=3,
        d_model=8,
        epochs=2,
        random_state=7,
    )
    base = train_transalpha(panel, ["f1", "f2"], **kwargs)

    # 1) Null out tail 2 days of OOS targets
    p_tail = panel.copy()
    tail_dates = sorted(p_tail["date"].unique())[-2:]
    p_tail.loc[p_tail["date"].isin(tail_dates), "target"] = np.nan
    res_tail = train_transalpha(p_tail, ["f1", "f2"], **kwargs)

    # 2) Null out ALL OOS targets
    p_nan = panel.copy()
    p_nan.loc[p_nan["date"] > train_end, "target"] = np.nan
    res_nan = train_transalpha(p_nan, ["f1", "f2"], **kwargs)

    # 3) Shuffle OOS targets
    p_shuf = panel.copy()
    oos_mask = p_shuf["date"] > train_end
    p_shuf.loc[oos_mask, "target"] = (
        p_shuf.loc[oos_mask, "target"].sample(frac=1.0, random_state=123).to_numpy()
    )
    res_shuf = train_transalpha(p_shuf, ["f1", "f2"], **kwargs)

    for other in (res_tail, res_nan, res_shuf):
        assert list(other["date"]) == list(base["date"])
        assert list(other["ticker"]) == list(base["ticker"])
        np.testing.assert_allclose(
            other["score"].to_numpy(), base["score"].to_numpy(), atol=1e-6
        )


def test_transalpha_predict_interface_does_not_require_target_column() -> None:
    from strategies.stock.transalpha.train import score_transalpha

    panel = _make_panel(n_days=8, n_tickers=6)
    cfg = TransAlphaConfig(num_features=2, seq_len=3, d_model=8)
    model = TransAlphaModel(cfg).eval()
    scores = score_transalpha(
        model, panel.drop(columns=["target"]), ["f1", "f2"], seq_len=3
    )
    assert len(scores) == 6 * 6  # (8 - 3 + 1) * 6


def test_immature_labels_excluded_from_training() -> None:
    panel = _make_panel(n_days=14, n_tickers=8)
    dates = sorted(panel["date"].unique())
    train_end = dates[9]
    # Mark last 2 training days as immature (available_at > train_end); earlier rows mature by dates[7]
    panel["label_available_at"] = panel["date"]
    panel.loc[panel["date"].isin(dates[8:10]), "label_available_at"] = pd.Timestamp(
        train_end
    ) + pd.Timedelta(days=5)
    # Also make target huge poison values on immature rows; if excluded, scores match clean-dropped
    p_poison = panel.copy()
    p_poison.loc[p_poison["date"].isin(dates[8:10]), "target"] = 1e6

    p_dropped = panel.loc[~panel["date"].isin(dates[8:10])].copy()

    res_poison = train_lightgbm_baseline(
        p_poison, ["f1", "f2"], train_end=train_end, params={"n_estimators": 10}
    )
    res_dropped = train_lightgbm_baseline(
        p_dropped, ["f1", "f2"], train_end=train_end, params={"n_estimators": 10}
    )
    assert list(res_poison["date"]) == list(res_dropped["date"])
    np.testing.assert_allclose(
        res_poison["score"].to_numpy(), res_dropped["score"].to_numpy(), atol=1e-6
    )


def test_evaluate_prediction_coverage_reports_without_reranking() -> None:
    from research.backtest_metrics import evaluate_prediction_coverage

    dates = pd.date_range("2024-01-02", periods=4, freq="B")
    scores = pd.DataFrame(
        [(d, f"{i + 1:06d}.SZ", float(i)) for d in dates for i in range(5)],
        columns=["date", "ticker", "score"],
    )
    scores_copy = scores.copy()
    targets = pd.DataFrame(
        [(d, f"{i + 1:06d}.SZ", 0.01 * i) for d in dates[:2] for i in range(5)],
        columns=["date", "ticker", "target"],
    )
    cov = evaluate_prediction_coverage(scores, targets)
    assert cov["total_predictions"] == 20.0
    assert cov["evaluable_predictions"] == 10.0
    assert cov["coverage"] == pytest.approx(0.5)
    pd.testing.assert_frame_equal(scores, scores_copy)
