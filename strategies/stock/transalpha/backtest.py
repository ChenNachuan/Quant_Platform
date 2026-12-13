"""SimBroker backtest wiring for precomputed TransAlpha model scores."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from execution.broker import SimBroker
from execution.fee_model import FeeModel
from research.cross_sectional_backtest import BaseCrossStrategy, CrossSectionalBacktest
from research.ml.signal import MLSignalAdapter

_KEYS = ["date", "ticker"]


class TransAlphaTopKStrategy(BaseCrossStrategy):
    """Long-only, equal-weight top-k strategy over ML scores.

    Score standardisation is delegated to :class:`MLSignalAdapter`, ensuring this
    strategy can accept either raw LightGBM or Transformer outputs without a
    model-specific portfolio construction path.
    """

    def __init__(
        self, scores: pd.DataFrame, top_k: int = 50, rebalance_freq: str = "daily"
    ) -> None:
        if top_k < 1:
            raise ValueError("top_k must be positive")
        if rebalance_freq not in ("daily", "weekly", "monthly"):
            raise ValueError("rebalance_freq must be daily, weekly, or monthly")
        self._scores = MLSignalAdapter.from_scores(scores)
        self._scores["date"] = pd.to_datetime(self._scores["date"])
        self._top_k = top_k
        self._rebalance_freq = rebalance_freq

    @property
    def universe(self) -> list[str]:
        return sorted(self._scores["ticker"].unique().tolist())

    @property
    def rebalance_freq(self) -> str:
        return self._rebalance_freq

    def on_rebalance(
        self, date: date, bars: pd.DataFrame, positions: dict, account
    ) -> dict[str, float]:
        """Choose deterministic top-k scores available at the decision date."""
        del bars, positions, account
        day = pd.Timestamp(date).normalize()
        rows = self._scores.loc[self._scores["date"].dt.normalize() == day]
        rows = (
            rows.dropna(subset=["score"])
            .sort_values(["score", "ticker"], ascending=[False, True], kind="mergesort")
            .head(self._top_k)
        )
        if rows.empty:
            return {}
        weight = 1.0 / len(rows)
        return {ticker: weight for ticker in rows["ticker"]}


def _turnover(results: list[dict]) -> float:
    previous: dict[str, float] = {}
    values: list[float] = []
    for result in results:
        current = result["weights"]
        names = set(previous) | set(current)
        values.append(
            0.5 * sum(abs(current.get(t, 0.0) - previous.get(t, 0.0)) for t in names)
        )
        previous = current
    return float(np.mean(values)) if values else 0.0


def _price_return_path(
    results: list[dict], bars: pd.DataFrame, dates: list[date]
) -> pd.Series:
    """Use close-to-close held-weight returns for Sharpe/drawdown observations.

    Orders themselves are still routed through SimBroker (and hence include its
    A-share lot, fee and T+1 execution rules).  The path is an observation series
    needed for risk statistics because the minimal broker ledger is not a
    time-series store.
    """
    close = bars.pivot(index="date", columns="ticker", values="close").sort_index()
    close.index = pd.to_datetime(close.index).date
    weights_by_date = {pd.Timestamp(r["date"]).date(): r["weights"] for r in results}
    nav = [1.0]
    active: dict[str, float] = {}
    ordered = sorted(dates)
    for previous_day, current_day in zip(ordered, ordered[1:]):
        if previous_day in weights_by_date:
            active = weights_by_date[previous_day]
        if (
            not active
            or previous_day not in close.index
            or current_day not in close.index
        ):
            nav.append(nav[-1])
            continue
        previous_prices = close.loc[previous_day]
        current_prices = close.loc[current_day]
        returns = [
            weight
            * (
                current_prices.get(ticker, np.nan) / previous_prices.get(ticker, np.nan)
                - 1.0
            )
            for ticker, weight in active.items()
        ]
        finite = [value for value in returns if np.isfinite(value)]
        nav.append(nav[-1] * (1.0 + sum(finite)))
    return pd.Series(nav, index=ordered)


def _summarize(
    results: list[dict],
    broker: SimBroker,
    bars: pd.DataFrame,
    dates: list[date],
    initial_cash: float,
) -> dict[str, float]:
    path = _price_return_path(results, bars, dates)
    total_return = broker.get_nav() / initial_cash - 1.0
    periods = max(len(path) - 1, 1)
    annualized = (1.0 + total_return) ** (252.0 / periods) - 1.0
    daily = path.pct_change().dropna()
    volatility = float(daily.std(ddof=1)) if len(daily) > 1 else float("nan")
    sharpe = (
        float(daily.mean() / volatility * np.sqrt(252.0))
        if volatility and np.isfinite(volatility) and volatility > 0
        else float("nan")
    )
    drawdown = path / path.cummax() - 1.0
    return {
        "total_return": float(total_return),
        "annualized_return": float(annualized),
        "sharpe": sharpe,
        "max_drawdown": float(drawdown.min()) if not drawdown.empty else 0.0,
        "turnover": _turnover(results),
    }


def run_backtest_comparison(
    bars: pd.DataFrame,
    lightgbm_scores: pd.DataFrame,
    transalpha_scores: pd.DataFrame,
    *,
    top_k: int = 50,
    rebalance_freq: str = "daily",
    initial_cash: float = 1_000_000.0,
    risk: dict | None = None,
) -> dict[str, dict[str, float]]:
    """Run the two model score sets through identical CrossSectionalBacktests."""
    required = {"date", "ticker", "open", "close", "volume"}
    missing = sorted(required - set(bars.columns))
    if missing:
        raise ValueError(f"bars is missing columns {missing}")
    work_bars = bars.copy()
    work_bars["date"] = pd.to_datetime(work_bars["date"])
    dates = sorted(work_bars["date"].dt.date.unique().tolist())
    if len(dates) < 2:
        raise ValueError("backtest requires at least two trading dates")

    def run(scores: pd.DataFrame) -> tuple[list[dict], SimBroker]:
        broker = SimBroker(
            {"initial_cash": initial_cash, "bars": work_bars, "risk": risk or {}}
        )
        strategy = TransAlphaTopKStrategy(
            scores, top_k=top_k, rebalance_freq=rebalance_freq
        )
        return CrossSectionalBacktest(broker).run(strategy, work_bars, dates), broker

    lgbm_results, lgbm_broker = run(lightgbm_scores)
    trans_results, trans_broker = run(transalpha_scores)
    return {
        "lightgbm": _summarize(
            lgbm_results, lgbm_broker, work_bars, dates, initial_cash
        ),
        "transalpha": _summarize(
            trans_results, trans_broker, work_bars, dates, initial_cash
        ),
    }


def evaluate_buffered_portfolio(
    preds: pd.DataFrame,
    targets: pd.DataFrame,
    *,
    top_k: int = 50,
    buffer_k: int = 150,
    top_pct: float | None = None,
    fee_model: FeeModel | type[FeeModel] | None = None,
) -> dict[str, float]:
    """Evaluate equal-weight score books with buffer turnover and trading costs.

    ``top_pct`` creates a fresh equal-weight top-percent book on each date and
    intentionally bypasses buffering.  Otherwise, an incumbent is retained if
    it remains inside ``buffer_k`` and empty slots are filled from the current
    score ranking.  Costs are applied to actual buys and sells separately using
    the platform's FeeModel rates; no notional is available here to model the
    per-order commission minimum.
    """
    if top_k < 1:
        raise ValueError("top_k must be positive")
    if top_pct is None and buffer_k < top_k:
        raise ValueError("buffer_k must be at least top_k")
    if top_pct is not None and not 0 < top_pct <= 1:
        raise ValueError("top_pct must be in (0, 1]")
    for frame, name, column in (
        (preds, "preds", "score"),
        (targets, "targets", "target"),
    ):
        if not set(_KEYS + [column]).issubset(frame.columns):
            raise ValueError(f"{name} must carry date, ticker, and {column}")
    score_frame = preds[_KEYS + ["score"]].copy()
    target_frame = targets[_KEYS + ["target"]].copy()
    for frame in (score_frame, target_frame):
        frame["date"] = pd.to_datetime(frame["date"])
        if frame.duplicated(_KEYS).any():
            raise ValueError(f"{frame.columns[-1]} data has duplicate (date, ticker)")
    panel = score_frame.merge(target_frame, on=_KEYS, how="inner").dropna(
        subset=["score", "target"]
    )
    panel["score"] = pd.to_numeric(panel["score"], errors="coerce")
    panel["target"] = pd.to_numeric(panel["target"], errors="coerce")
    panel = panel.loc[np.isfinite(panel["score"]) & np.isfinite(panel["target"])]
    if panel.empty:
        raise ValueError("preds and targets have no finite overlapping rows")
    if panel.empty:
        raise ValueError("preds and targets have no finite overlapping rows")

    source = FeeModel if fee_model is None else fee_model
    buy_cost = (
        float(source.COMMISSION_RATE)
        + float(source.TRANSFER_FEE_RATE)
        + float(source.SLIPPAGE_RATE)
    )
    sell_cost = (
        float(source.COMMISSION_RATE)
        + float(source.STAMP_TAX_RATE)
        + float(source.TRANSFER_FEE_RATE)
        + float(source.SLIPPAGE_RATE)
    )
    previous: dict[str, float] = {}
    gross_returns: list[float] = []
    net_returns: list[float] = []
    one_way_turnovers: list[float] = []

    for _, day in panel.groupby("date", sort=True):
        ranked = day.sort_values(
            ["score", "ticker"], ascending=[False, True], kind="mergesort"
        ).reset_index(drop=True)
        if top_pct is not None:
            count = max(1, int(np.ceil(len(ranked) * top_pct)))
            selected = ranked.head(count)["ticker"].tolist()
        else:
            ranks = {ticker: rank for rank, ticker in enumerate(ranked["ticker"], 1)}
            selected = [
                ticker
                for ticker in previous
                if ranks.get(ticker, buffer_k + 1) <= buffer_k
            ][:top_k]
            selected_set = set(selected)
            selected.extend(
                ticker
                for ticker in ranked["ticker"]
                if ticker not in selected_set and len(selected) < top_k
            )
        current = {ticker: 1.0 / len(selected) for ticker in selected}
        names = set(previous) | set(current)
        buys = sum(
            max(current.get(ticker, 0.0) - previous.get(ticker, 0.0), 0.0)
            for ticker in names
        )
        sells = sum(
            max(previous.get(ticker, 0.0) - current.get(ticker, 0.0), 0.0)
            for ticker in names
        )
        one_way_turnovers.append(
            0.5 * sum(abs(current.get(t, 0.0) - previous.get(t, 0.0)) for t in names)
        )
        held_returns = (
            day.set_index("ticker").loc[selected, "target"].to_numpy(dtype="float64")
        )
        gross = float(held_returns.mean())
        transaction_cost = buys * buy_cost + sells * sell_cost
        gross_returns.append(gross)
        net_returns.append((1.0 + gross) * (1.0 - transaction_cost) - 1.0)
        previous = current

    def annualized(returns: list[float]) -> float:
        nav = float(np.prod(1.0 + np.asarray(returns, dtype="float64")))
        return nav ** (252.0 / len(returns)) - 1.0 if nav > 0 else -1.0

    net_path = pd.Series(np.cumprod(1.0 + np.asarray(net_returns, dtype="float64")))
    net_daily = np.asarray(net_returns, dtype="float64")
    daily_std = float(net_daily.std(ddof=1)) if len(net_daily) > 1 else float("nan")
    net_sharpe = (
        float(net_daily.mean() / daily_std * np.sqrt(252.0))
        if np.isfinite(daily_std) and daily_std > 0
        else float("nan")
    )
    maximum_drawdown = float((net_path / net_path.cummax() - 1.0).min())
    gross_annualized = annualized(gross_returns)
    net_annualized = annualized(net_returns)
    turnover = float(np.mean(one_way_turnovers))
    return {
        "gross_annualized_return": gross_annualized,
        "net_annualized_return": net_annualized,
        "net_sharpe": net_sharpe,
        "max_drawdown": maximum_drawdown,
        "mean_one_way_turnover": turnover,
        # Short aliases keep this lightweight evaluator convenient in notebooks.
        "gross_return": gross_annualized,
        "net_return": net_annualized,
        "turnover": turnover,
    }


def evaluate_index_enhancement_backtest(
    predictions: pd.DataFrame,
    targets: pd.DataFrame,
    bench_weights: pd.DataFrame,
    *,
    industry_df: pd.DataFrame | None = None,
    mcap_df: pd.DataFrame | None = None,
    config: object | None = None,
    buy_cost: float | None = None,
    sell_cost: float | None = None,
) -> dict[str, float]:
    """Run daily CSI-500 / benchmark index-enhancement backtest via HiGHS LP."""
    from execution.index_enhancement import (
        IndexEnhancementConfig,
        optimize_index_enhancement_weights,
    )

    if buy_cost is None:
        buy_cost = (
            FeeModel.COMMISSION_RATE
            + FeeModel.TRANSFER_FEE_RATE
            + FeeModel.SLIPPAGE_RATE
        )
    if sell_cost is None:
        sell_cost = (
            FeeModel.COMMISSION_RATE
            + FeeModel.STAMP_TAX_RATE
            + FeeModel.TRANSFER_FEE_RATE
            + FeeModel.SLIPPAGE_RATE
        )
    cfg = config or IndexEnhancementConfig()

    merged = predictions[["date", "ticker", "score"]].merge(
        targets[["date", "ticker", "target"]], on=["date", "ticker"], how="inner"
    )
    merged["date"] = pd.to_datetime(merged["date"])
    bw = bench_weights.copy()
    bw["date"] = pd.to_datetime(bw["date"])
    if "weight" not in bw.columns:
        bw["weight"] = 1.0

    if industry_df is not None:
        ind_map = (
            industry_df.drop_duplicates("ticker")
            .set_index("ticker")["industry"]
            .astype("category")
            .cat.codes.to_dict()
        )
    else:
        ind_map = {}

    mcap_lookup = (
        mcap_df.assign(date=pd.to_datetime(mcap_df["date"]))
        if mcap_df is not None
        else None
    )

    # Monthly/sparse index weights: forward-fill latest known composition per date
    bw_dates = sorted(bw["date"].unique())
    bw_by_date = {d: g for d, g in bw.groupby("date", sort=True)}

    prev_weights: dict[str, float] = {}
    port_net_rets: list[float] = []
    bench_rets: list[float] = []
    turnovers: list[float] = []
    ic_hist: list[float] = []
    sigma_hist: list[float] = []

    for dt, day in merged.groupby("date", sort=True):
        day = day.dropna(subset=["score", "target"]).reset_index(drop=True)
        if day.empty:
            continue
        elig_bw = [d for d in bw_dates if d <= dt]
        if not elig_bw:
            continue
        b_slice = bw_by_date[elig_bw[-1]][["ticker", "weight"]].copy()
        day_b = day.merge(b_slice, on="ticker", how="inner")
        if len(day_b) < 10:
            continue
        wb = day_b["weight"].to_numpy(dtype=np.float64)
        wb_sum = float(np.sum(wb))
        if wb_sum <= 0.0:
            continue
        wb = wb / wb_sum

        scores = day_b["score"].to_numpy(dtype=np.float64)
        std_s = float(np.std(scores))
        z_score = (
            (scores - np.mean(scores)) / std_s
            if std_s > 1e-12
            else scores - np.mean(scores)
        )

        # Grinold calibration: map z-score into decimal expected return scale
        ic_roll = (
            float(np.clip(np.mean(ic_hist[-60:]), 0.02, 0.12))
            if len(ic_hist) >= 10
            else 0.068
        )
        sig_roll = (
            float(np.clip(np.mean(sigma_hist[-20:]), 0.01, 0.06))
            if len(sigma_hist) >= 5
            else 0.025
        )
        alpha = ic_roll * sig_roll * z_score

        rets = day_b["target"].to_numpy(dtype=np.float64)
        ic_day = pd.Series(z_score).corr(pd.Series(rets), method="spearman")
        if pd.notna(ic_day):
            ic_hist.append(float(ic_day))
        ret_std = float(np.std(rets))
        if np.isfinite(ret_std) and ret_std > 0.0:
            sigma_hist.append(ret_std)

        tickers = day_b["ticker"].tolist()
        wp = np.asarray([prev_weights.get(t, 0.0) for t in tickers], dtype=np.float64)
        ind_arr = (
            np.asarray([ind_map.get(t, -1) for t in tickers], dtype=np.int64)
            if ind_map
            else None
        )
        z_mcap = None
        if mcap_lookup is not None:
            m_day = mcap_lookup.loc[
                mcap_lookup["date"] == dt, ["ticker", "ln_market_cap"]
            ]
            if not m_day.empty:
                m_vals = (
                    day_b[["ticker"]]
                    .merge(m_day, on="ticker", how="left")["ln_market_cap"]
                    .to_numpy(dtype=np.float64)
                )
                if np.any(np.isfinite(m_vals)):
                    m_mean = float(np.nanmean(m_vals))
                    m_std = float(np.nanstd(m_vals))
                    z_mcap = np.nan_to_num(
                        (m_vals - m_mean) / (m_std if m_std > 1e-8 else 1.0),
                        nan=0.0,
                    )

        w_opt, _ = optimize_index_enhancement_weights(
            alpha,
            wb,
            wp,
            industries=ind_arr,
            z_mcap=z_mcap,
            config=cfg,
        )
        buys = float(np.sum(np.maximum(w_opt - wp, 0.0)))
        sells = float(np.sum(np.maximum(wp - w_opt, 0.0)))
        turnovers.append(0.5 * (buys + sells))

        gross = float(np.dot(w_opt, rets))
        cost = buys * buy_cost + sells * sell_cost
        port_net_rets.append((1.0 + gross) * (1.0 - cost) - 1.0)
        bench_rets.append(float(np.dot(wb, rets)))
        prev_weights = {t: float(w) for t, w in zip(tickers, w_opt) if w > 1e-8}

    if not port_net_rets:
        raise ValueError(
            "no overlapping benchmark dates for index-enhancement backtest"
        )

    p_arr = np.asarray(port_net_rets, dtype=np.float64)
    b_arr = np.asarray(bench_rets, dtype=np.float64)
    ex_arr = p_arr - b_arr

    def _ann(arr: np.ndarray) -> float:
        nav = float(np.prod(1.0 + arr))
        return nav ** (252.0 / len(arr)) - 1.0 if nav > 0 else -1.0

    p_ann = _ann(p_arr)
    b_ann = _ann(b_arr)
    ex_std = float(ex_arr.std(ddof=1)) if len(ex_arr) > 1 else float("nan")
    ir = (
        float(ex_arr.mean() / ex_std * np.sqrt(252.0))
        if np.isfinite(ex_std) and ex_std > 0
        else float("nan")
    )
    p_std = float(p_arr.std(ddof=1)) if len(p_arr) > 1 else float("nan")
    sharpe = (
        float(p_arr.mean() / p_std * np.sqrt(252.0))
        if np.isfinite(p_std) and p_std > 0
        else float("nan")
    )
    nav_path = pd.Series(np.cumprod(1.0 + p_arr))
    mdd = float((nav_path / nav_path.cummax() - 1.0).min())
    return {
        "net_annualized_return": p_ann,
        "bench_annualized_return": b_ann,
        "net_excess_return": p_ann - b_ann,
        "information_ratio": ir,
        "net_sharpe": sharpe,
        "max_drawdown": mdd,
        "mean_one_way_turnover": float(np.mean(turnovers)),
        "n_dates": float(len(p_arr)),
    }
