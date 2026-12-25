"""Centralized evaluation metrics, style-alpha attribution, and buffered/IE backtest evaluators."""

from __future__ import annotations

from datetime import date
from typing import Literal

import numpy as np
import pandas as pd
from scipy.stats import norm, t as student_t

from execution.fee_model import FeeModel
from execution.index_enhancement import (
    IndexEnhancementConfig,
    optimize_index_enhancement_weights,
)
from research.cross_sectional_backtest import _select_rebalance_dates
from research.labeling import forward_open_return
from research.post_processor import neutralize

_KEYS = ["date", "ticker"]


def summarize_return_series(returns: pd.Series) -> dict[str, float]:
    """Compute annualized return, Sharpe, and max drawdown from a daily return series."""
    r = returns.dropna()
    if r.empty:
        return {
            "annualized_return": float("nan"),
            "sharpe": float("nan"),
            "max_drawdown": 0.0,
        }
    nav = (1.0 + r).cumprod()
    ann = (
        float(nav.iloc[-1]) ** (252.0 / len(r)) - 1.0
        if float(nav.iloc[-1]) > 0
        else -1.0
    )
    std = float(r.std(ddof=1)) if len(r) > 1 else float("nan")
    sr = (
        float(r.mean() / std * np.sqrt(252.0))
        if np.isfinite(std) and std > 0
        else float("nan")
    )
    mdd = float((nav / nav.cummax() - 1.0).min())
    return {"annualized_return": ann, "sharpe": sr, "max_drawdown": mdd}


def turnover_from_results(results: list[dict]) -> float:
    """Compute mean one-way turnover from backtest step results."""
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


def price_return_path(
    results: list[dict],
    bars: pd.DataFrame,
    dates: list[date],
    *,
    price_convention: Literal["open", "close"] = "open",
) -> pd.Series:
    """Build held-weight NAV path using ``open`` (default) or ``close`` prices.

    Defaulting to ``open`` aligns risk statistics (Sharpe / max drawdown) with
    ``SimBroker`` T+1 open fills and ``forward_open_return`` labels.
    """
    if price_convention not in ("open", "close"):
        raise ValueError("price_convention must be 'open' or 'close'")
    if price_convention not in bars.columns:
        raise ValueError(f"bars is missing column {price_convention!r}")

    work = bars[["date", "ticker", price_convention]].copy()
    if "adjfactor" in bars.columns:
        work[price_convention] = pd.to_numeric(
            work[price_convention], errors="coerce"
        ) * pd.to_numeric(bars["adjfactor"], errors="coerce")
    else:
        work[price_convention] = pd.to_numeric(work[price_convention], errors="coerce")

    prices = work.pivot(
        index="date", columns="ticker", values=price_convention
    ).sort_index()
    prices.index = pd.to_datetime(prices.index).date
    weights_by_date = {pd.Timestamp(r["date"]).date(): r["weights"] for r in results}

    ordered = sorted(dates)
    nav = [1.0]
    active: dict[str, float] = {}
    if price_convention == "open":
        # Decision on date d fills at d+1 open and realizes return over (d+1 open -> d+2 open).
        for idx in range(len(ordered) - 1):
            decision_day = ordered[idx]
            next_day = ordered[idx + 1]
            if decision_day in weights_by_date:
                active = weights_by_date[decision_day]
            exit_day = ordered[idx + 2] if idx + 2 < len(ordered) else None
            if (
                not active
                or exit_day is None
                or next_day not in prices.index
                or exit_day not in prices.index
            ):
                nav.append(nav[-1])
                continue
            p_entry = prices.loc[next_day]
            p_exit = prices.loc[exit_day]
            returns = [
                w * (p_exit.get(t, np.nan) / p_entry.get(t, np.nan) - 1.0)
                for t, w in active.items()
            ]
            finite = [v for v in returns if np.isfinite(v)]
            nav.append(nav[-1] * (1.0 + sum(finite)))
    else:
        for previous_day, current_day in zip(ordered, ordered[1:]):
            if previous_day in weights_by_date:
                active = weights_by_date[previous_day]
            if (
                not active
                or previous_day not in prices.index
                or current_day not in prices.index
            ):
                nav.append(nav[-1])
                continue
            previous_prices = prices.loc[previous_day]
            current_prices = prices.loc[current_day]
            returns = [
                weight
                * (
                    current_prices.get(ticker, np.nan)
                    / previous_prices.get(ticker, np.nan)
                    - 1.0
                )
                for ticker, weight in active.items()
            ]
            finite = [value for value in returns if np.isfinite(value)]
            nav.append(nav[-1] * (1.0 + sum(finite)))
    return pd.Series(nav, index=ordered)


def summarize_backtest(
    results: list[dict],
    broker: object,
    bars: pd.DataFrame,
    dates: list[date],
    initial_cash: float,
    *,
    price_convention: Literal["open", "close"] = "open",
    nav_series: pd.Series | None = None,
) -> dict[str, float]:
    """Summarize backtest performance from the unified actual account NAV series.

    When *nav_series* is provided (standard P05 path), ``total_return``,
    ``annualized_return``, ``volatility``, ``sharpe``, and ``max_drawdown`` are
    all derived strictly from that single account NAV sequence. The theoretical
    ``price_return_path`` is retained only as a fallback/research diagnostic.
    """
    broker_total_return = float(broker.get_nav() / initial_cash - 1.0)  # type: ignore[attr-defined]
    if nav_series is not None and not nav_series.dropna().empty:
        nav = nav_series.dropna().astype("float64")
        total_return = float(nav.iloc[-1] / initial_cash - 1.0)
        periods = max(len(nav) - 1, 1)
        annualized = (
            (1.0 + total_return) ** (252.0 / periods) - 1.0
            if total_return > -1.0
            else -1.0
        )
        daily = nav.pct_change().dropna()
        volatility = float(daily.std(ddof=1)) if len(daily) > 1 else float("nan")
        sharpe = (
            float(daily.mean() / volatility * np.sqrt(252.0))
            if volatility and np.isfinite(volatility) and volatility > 0
            else float("nan")
        )
        drawdown = nav / nav.cummax() - 1.0
        return {
            "total_return": float(total_return),
            "broker_total_return": float(broker_total_return),
            "annualized_return": float(annualized),
            "volatility": float(volatility),
            "sharpe": sharpe,
            "max_drawdown": float(drawdown.min()) if not drawdown.empty else 0.0,
            "turnover": turnover_from_results(results),
        }

    path = price_return_path(results, bars, dates, price_convention=price_convention)
    path_total_return = float(path.iloc[-1] - 1.0) if not path.empty else 0.0
    total_return = (
        path_total_return if price_convention == "open" else broker_total_return
    )
    periods = max(len(path) - 1, 1)
    annualized = (
        (1.0 + total_return) ** (252.0 / periods) - 1.0 if total_return > -1.0 else -1.0
    )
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
        "broker_total_return": float(broker_total_return),
        "annualized_return": float(annualized),
        "volatility": float(volatility),
        "sharpe": sharpe,
        "max_drawdown": float(drawdown.min()) if not drawdown.empty else 0.0,
        "turnover": turnover_from_results(results),
    }


def _fee_rates(
    fee_model: FeeModel | type[FeeModel] | None = None,
) -> tuple[float, float]:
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
    return buy_cost, sell_cost


def evaluate_buffered_portfolio(
    preds: pd.DataFrame,
    targets: pd.DataFrame,
    *,
    top_k: int = 50,
    buffer_k: int = 150,
    top_pct: float | None = None,
    fee_model: FeeModel | type[FeeModel] | None = None,
    rebalance_freq: Literal["daily", "weekly", "biweekly", "monthly"] = "daily",
    no_trade_band: float = 0.0,
    min_holding_days: int = 1,
    ewma_alpha: float | None = None,
    return_series: bool = False,
) -> dict[str, float] | tuple[dict[str, float], pd.DataFrame]:
    """Evaluate equal-weight score books with buffer, dampening layers, and trading costs."""
    if top_k < 1:
        raise ValueError("top_k must be positive")
    if top_pct is None and buffer_k < top_k:
        raise ValueError("buffer_k must be at least top_k")
    if top_pct is not None and not 0 < top_pct <= 1:
        raise ValueError("top_pct must be in (0, 1]")
    if rebalance_freq not in ("daily", "weekly", "biweekly", "monthly"):
        raise ValueError("rebalance_freq must be daily, weekly, biweekly, or monthly")
    if no_trade_band < 0:
        raise ValueError("no_trade_band must be non-negative")
    if min_holding_days < 1:
        raise ValueError("min_holding_days must be at least 1")
    if ewma_alpha is not None and not 0 < ewma_alpha <= 1:
        raise ValueError("ewma_alpha must be in (0, 1]")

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

    if ewma_alpha is not None:
        panel = panel.sort_values(["ticker", "date"], kind="mergesort")
        panel["score"] = panel.groupby("ticker", sort=False)["score"].transform(
            lambda s: s.ewm(alpha=ewma_alpha, adjust=False).mean()
        )

    all_dates = sorted(panel["date"].dt.date.unique().tolist())
    if rebalance_freq == "biweekly":
        weekly = _select_rebalance_dates(all_dates, "weekly")
        rebalance_dates = set(weekly[::2])
    else:
        rebalance_dates = set(_select_rebalance_dates(all_dates, rebalance_freq))

    buy_cost, sell_cost = _fee_rates(fee_model)
    previous: dict[str, float] = {}
    held_days: dict[str, int] = {}
    completed_holds: list[int] = []
    gross_returns: list[float] = []
    net_returns: list[float] = []
    one_way_turnovers: list[float] = []
    eval_dates: list[pd.Timestamp] = []

    for dt, day in panel.groupby("date", sort=True):
        eval_dates.append(pd.Timestamp(dt))
        day_date = pd.Timestamp(dt).date()
        ranked = day.sort_values(
            ["score", "ticker"], ascending=[False, True], kind="mergesort"
        ).reset_index(drop=True)
        avail = set(ranked["ticker"])

        if day_date in rebalance_dates or not previous:
            if top_pct is not None:
                count = max(1, int(np.ceil(len(ranked) * top_pct)))
                selected = ranked.head(count)["ticker"].tolist()
            else:
                ranks = {
                    ticker: rank for rank, ticker in enumerate(ranked["ticker"], 1)
                }
                kept = [
                    ticker
                    for ticker in previous
                    if ticker in avail
                    and (
                        ranks.get(ticker, buffer_k + 1) <= buffer_k
                        or held_days.get(ticker, 0) < min_holding_days
                    )
                ][:top_k]
                kept_set = set(kept)
                kept.extend(
                    ticker
                    for ticker in ranked["ticker"]
                    if ticker not in kept_set and len(kept) < top_k
                )
                selected = kept
            candidate = (
                {ticker: 1.0 / len(selected) for ticker in selected} if selected else {}
            )
            if no_trade_band > 0.0 and previous:
                all_names = set(previous) | set(candidate)
                diff = 0.5 * sum(
                    abs(candidate.get(t, 0.0) - previous.get(t, 0.0)) for t in all_names
                )
                if diff <= no_trade_band:
                    candidate = {t: w for t, w in previous.items() if t in avail}
                    total_w = sum(candidate.values())
                    if total_w > 0:
                        candidate = {t: w / total_w for t, w in candidate.items()}
            current = candidate
        else:
            current = {t: w for t, w in previous.items() if t in avail}
            total_w = sum(current.values())
            if total_w > 0:
                current = {t: w / total_w for t, w in current.items()}

        for t in list(held_days):
            if t not in current:
                completed_holds.append(held_days.pop(t))
        for t in current:
            held_days[t] = held_days.get(t, 0) + 1

        names = set(previous) | set(current)
        buys = sum(max(current.get(t, 0.0) - previous.get(t, 0.0), 0.0) for t in names)
        sells = sum(max(previous.get(t, 0.0) - current.get(t, 0.0), 0.0) for t in names)
        one_way_turnovers.append(
            0.5 * sum(abs(current.get(t, 0.0) - previous.get(t, 0.0)) for t in names)
        )
        day_targets = day.set_index("ticker")["target"]
        gross = float(
            sum(
                w * float(day_targets.loc[t])
                for t, w in current.items()
                if t in day_targets.index
            )
        )
        transaction_cost = buys * buy_cost + sells * sell_cost
        gross_returns.append(gross)
        net_returns.append((1.0 + gross) * (1.0 - transaction_cost) - 1.0)
        previous = current

    completed_holds.extend(held_days.values())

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
    holds_arr = np.asarray(completed_holds, dtype="float64")
    summary = {
        "gross_annualized_return": gross_annualized,
        "net_annualized_return": net_annualized,
        "net_sharpe": net_sharpe,
        "max_drawdown": maximum_drawdown,
        "mean_one_way_turnover": turnover,
        "avg_holding_days": float(np.mean(holds_arr)) if len(holds_arr) else 0.0,
        "holding_days_p50": float(np.median(holds_arr)) if len(holds_arr) else 0.0,
        "holding_days_p90": float(np.percentile(holds_arr, 90))
        if len(holds_arr)
        else 0.0,
        "gross_return": gross_annualized,
        "net_return": net_annualized,
        "turnover": turnover,
    }
    if return_series:
        series_df = pd.DataFrame(
            {
                "date": eval_dates,
                "gross_ret": gross_returns,
                "net_ret": net_returns,
                "turnover": one_way_turnovers,
            }
        )
        return summary, series_df
    return summary


def evaluate_index_enhancement_backtest(
    predictions: pd.DataFrame,
    targets: pd.DataFrame,
    bench_weights: pd.DataFrame,
    *,
    industry_df: pd.DataFrame | None = None,
    mcap_df: pd.DataFrame | None = None,
    config: IndexEnhancementConfig | None = None,
    buy_cost: float | None = None,
    sell_cost: float | None = None,
    return_series: bool = False,
) -> dict[str, float] | tuple[dict[str, float], pd.DataFrame]:
    """Run daily benchmark index-enhancement backtest via HiGHS LP."""
    default_buy, default_sell = _fee_rates()
    buy_rate = default_buy if buy_cost is None else buy_cost
    sell_rate = default_sell if sell_cost is None else sell_cost
    cfg = config or IndexEnhancementConfig()

    merged = predictions[_KEYS + ["score"]].merge(
        targets[_KEYS + ["target"]], on=_KEYS, how="inner"
    )
    merged["date"] = pd.to_datetime(merged["date"])
    bw = bench_weights.copy()
    bw["date"] = pd.to_datetime(bw["date"])
    if "weight" not in bw.columns:
        bw["weight"] = 1.0

    ind_map = (
        industry_df.drop_duplicates("ticker")
        .set_index("ticker")["industry"]
        .astype("category")
        .cat.codes.to_dict()
        if industry_df is not None
        else {}
    )
    mcap_lookup = (
        mcap_df.assign(date=pd.to_datetime(mcap_df["date"]))
        if mcap_df is not None
        else None
    )

    bw_dates = sorted(bw["date"].unique())
    bw_by_date = {d: g for d, g in bw.groupby("date", sort=True)}

    prev_weights: dict[str, float] = {}
    port_net_rets: list[float] = []
    bench_rets: list[float] = []
    turnovers: list[float] = []
    eval_dates: list[pd.Timestamp] = []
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
        cost = buys * buy_rate + sells * sell_rate
        port_net_rets.append((1.0 + gross) * (1.0 - cost) - 1.0)
        bench_rets.append(float(np.dot(wb, rets)))
        eval_dates.append(pd.Timestamp(dt))
        prev_weights = {t: float(w) for t, w in zip(tickers, w_opt) if w > 1e-8}

    if not port_net_rets:
        raise ValueError("No valid dates for index enhancement backtest")

    port_arr = np.asarray(port_net_rets, dtype=np.float64)
    bench_arr = np.asarray(bench_rets, dtype=np.float64)
    excess_arr = port_arr - bench_arr
    port_nav = float(np.prod(1.0 + port_arr))
    bench_nav = float(np.prod(1.0 + bench_arr))
    n_days = len(port_arr)
    port_ann = port_nav ** (252.0 / n_days) - 1.0 if port_nav > 0 else -1.0
    bench_ann = bench_nav ** (252.0 / n_days) - 1.0 if bench_nav > 0 else -1.0
    ex_nav = float(np.prod(1.0 + excess_arr))
    ex_ann = ex_nav ** (252.0 / n_days) - 1.0 if ex_nav > 0 else -1.0
    ex_std = float(np.std(excess_arr, ddof=1)) if n_days > 1 else float("nan")
    te = ex_std * np.sqrt(252.0) if np.isfinite(ex_std) else float("nan")
    ir = (
        float(np.mean(excess_arr) / ex_std * np.sqrt(252.0))
        if np.isfinite(ex_std) and ex_std > 0
        else float("nan")
    )
    port_std = float(np.std(port_arr, ddof=1)) if n_days > 1 else float("nan")
    net_sharpe = (
        float(np.mean(port_arr) / port_std * np.sqrt(252.0))
        if np.isfinite(port_std) and port_std > 0
        else float("nan")
    )
    nav_series = pd.Series(np.cumprod(1.0 + port_arr))
    max_dd = float((nav_series / nav_series.cummax() - 1.0).min())
    summary = {
        "port_annualized_return": port_ann,
        "bench_annualized_return": bench_ann,
        "excess_annualized_return": ex_ann,
        "tracking_error": float(te),
        "information_ratio": ir,
        "net_sharpe": net_sharpe,
        "max_drawdown": max_dd,
        "mean_one_way_turnover": float(np.mean(turnovers)),
        "n_dates": float(n_days),
    }
    if return_series:
        series_df = pd.DataFrame(
            {
                "date": eval_dates,
                "port_net_ret": port_arr,
                "bench_ret": bench_arr,
                "excess_ret": excess_arr,
                "turnover": turnovers,
            }
        )
        return summary, series_df
    return summary


def evaluate_stratified_ic(
    preds: pd.DataFrame,
    targets: pd.DataFrame,
    index_weights: pd.DataFrame | None = None,
) -> dict[str, dict[str, float]]:
    """Evaluate daily RankIC/ICIR and top-minus-bottom quintile returns by universe."""
    for frame, name, value in (
        (preds, "preds", "score"),
        (targets, "targets", "target"),
    ):
        missing = [col for col in (*_KEYS, value) if col not in frame]
        if missing:
            raise ValueError(f"{name} is missing columns {missing}")
    joined = preds[_KEYS + ["score"]].merge(
        targets[_KEYS + ["target"]], on=_KEYS, how="inner"
    )
    joined["date"] = pd.to_datetime(joined["date"])

    def metrics(frame: pd.DataFrame) -> dict[str, float]:
        daily_ic = (
            frame.groupby("date", sort=True)
            .apply(
                lambda item: item["score"].corr(item["target"], method="spearman"),
                include_groups=False,
            )
            .dropna()
        )
        spreads: list[float] = []
        for _, item in frame.groupby("date", sort=True):
            if len(item) < 5 or item["score"].nunique() < 2:
                continue
            q = pd.qcut(item["score"].rank(method="first"), 5, labels=False)
            spreads.append(
                float(
                    item.loc[q == 4, "target"].mean()
                    - item.loc[q == 0, "target"].mean()
                )
            )
        ic = float(daily_ic.mean()) if len(daily_ic) else float("nan")
        std = float(daily_ic.std(ddof=1)) if len(daily_ic) > 1 else float("nan")
        return {
            "rank_ic": ic,
            "icir": ic / std if std and np.isfinite(std) and std != 0 else float("nan"),
            "quantile_spread": float(np.mean(spreads)) if spreads else float("nan"),
            "n_dates": float(len(daily_ic)),
        }

    output = {"All-A": metrics(joined)}
    if index_weights is not None:
        if not {"date", "ticker"}.issubset(index_weights):
            raise ValueError("index_weights must carry date and ticker")
        weight_col = next(
            (col for col in ("index_code", "index", "symbol") if col in index_weights),
            None,
        )
        if weight_col is None:
            raise ValueError("index_weights must carry index_code, index, or symbol")
        weights = index_weights.copy()
        weights["date"] = pd.to_datetime(weights["date"])
        for code, label in (
            ("000300.SH", "CSI 300"),
            ("000905.SH", "CSI 500"),
            ("000852.SH", "CSI 1000"),
        ):
            keys = weights.loc[weights[weight_col] == code, _KEYS].drop_duplicates()
            output[label] = metrics(joined.merge(keys, on=_KEYS, how="inner"))
    return output


def evaluate_pure_alpha_ic(
    preds: pd.DataFrame,
    targets: pd.DataFrame,
    *,
    industry_df: pd.DataFrame | None = None,
    mcap_df: pd.DataFrame | None = None,
    index_weights: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Report IC after daily industry-and-size neutralisation of model scores."""
    if not set(_KEYS + ["score"]).issubset(preds.columns):
        raise ValueError("preds must carry date, ticker, and score")
    if not set(_KEYS + ["target"]).issubset(targets.columns):
        raise ValueError("targets must carry date, ticker, and target")
    scores = preds[_KEYS + ["score"]].copy()
    scores["date"] = pd.to_datetime(scores["date"])
    if industry_df is not None and mcap_df is not None:
        if not set(_KEYS + ["industry"]).issubset(industry_df.columns):
            raise ValueError("industry_df must carry date, ticker, and industry")
        if not set(_KEYS + ["ln_market_cap"]).issubset(mcap_df.columns):
            raise ValueError("mcap_df must carry date, ticker, and ln_market_cap")
        industry = industry_df[_KEYS + ["industry"]].copy()
        market_cap = mcap_df[_KEYS + ["ln_market_cap"]].copy()
        for frame in (industry, market_cap):
            frame["date"] = pd.to_datetime(frame["date"])
            if frame.duplicated(_KEYS).any():
                raise ValueError("neutralisation metadata has duplicate (date, ticker)")
        scores = scores.merge(industry, on=_KEYS, how="left").merge(
            market_cap, on=_KEYS, how="left"
        )
        scores = neutralize(
            scores,
            "score",
            industry_col="industry",
            size_col="ln_market_cap",
        )
        scores = scores[_KEYS + ["score"]]
    overall = evaluate_stratified_ic(scores, targets, index_weights)
    by_year: dict[str, dict[str, dict[str, float]]] = {}
    for year, year_scores in scores.groupby(scores["date"].dt.year, sort=True):
        if pd.isna(year):
            continue
        year_start = pd.Timestamp(year=int(year), month=1, day=1)
        year_end = year_start + pd.DateOffset(years=1) - pd.Timedelta(days=1)
        year_targets = targets.copy()
        year_targets["date"] = pd.to_datetime(year_targets["date"])
        year_targets = year_targets.loc[
            year_targets["date"].between(year_start, year_end)
        ]
        year_weights = index_weights
        if index_weights is not None:
            year_weights = index_weights.copy()
            year_weights["date"] = pd.to_datetime(year_weights["date"])
            year_weights = year_weights.loc[
                year_weights["date"].between(year_start, year_end)
            ]
        by_year[str(int(year))] = evaluate_stratified_ic(
            year_scores, year_targets, year_weights
        )
    return {**overall, "by_year": by_year}


def compute_ic_decay(
    preds: pd.DataFrame,
    bars_daily: pd.DataFrame,
    *,
    horizons: tuple[int, ...] = (1, 2, 3, 5, 10, 20),
) -> pd.DataFrame:
    """Measure RankIC and ICIR across forward horizons ``h`` to locate alpha half-life."""
    rows: list[dict[str, float]] = []
    for horizon in horizons:
        target_series = forward_open_return(bars_daily, horizon=horizon)
        targets = bars_daily[_KEYS].copy()
        targets["target"] = target_series
        stats = evaluate_stratified_ic(preds, targets)["All-A"]
        rows.append(
            {
                "horizon": float(horizon),
                "rank_ic": stats["rank_ic"],
                "icir": stats["icir"],
                "quantile_spread": stats["quantile_spread"],
                "n_dates": stats["n_dates"],
            }
        )
    return pd.DataFrame(rows)


def compute_style_alpha(
    daily_returns: pd.Series,
    style_factors: pd.DataFrame,
) -> dict[str, float]:
    """Regress daily portfolio returns on style/industry factors to extract pure alpha."""
    aligned = pd.concat(
        [daily_returns.rename("_port_ret"), style_factors], axis=1, join="inner"
    ).dropna()
    n_obs = len(aligned)
    if n_obs < 5:
        raise ValueError("Need at least 5 aligned observations for style regression")
    y = aligned["_port_ret"].to_numpy(dtype="float64")
    x_factors = aligned.drop(columns=["_port_ret"]).to_numpy(dtype="float64")
    x_mat = np.column_stack([np.ones(n_obs, dtype="float64"), x_factors])
    beta, _, _, _ = np.linalg.lstsq(x_mat, y, rcond=None)
    residuals = y - x_mat @ beta
    dof = max(n_obs - x_mat.shape[1], 1)
    sigma2 = float(np.sum(residuals**2) / dof)
    cov = sigma2 * np.linalg.pinv(x_mat.T @ x_mat)
    se_alpha = float(np.sqrt(max(cov[0, 0], 0.0)))
    alpha_daily = float(beta[0])
    t_stat = alpha_daily / se_alpha if se_alpha > 1e-12 else float("nan")
    p_val = (
        float(2.0 * (1.0 - student_t.cdf(abs(t_stat), df=dof)))
        if np.isfinite(t_stat)
        else float("nan")
    )
    ss_tot = float(np.sum((y - np.mean(y)) ** 2))
    r2 = 1.0 - float(np.sum(residuals**2)) / ss_tot if ss_tot > 1e-12 else 0.0
    return {
        "annualized_alpha": alpha_daily * 252.0,
        "daily_alpha": alpha_daily,
        "alpha_t_stat": t_stat,
        "alpha_p_value": p_val,
        "r_squared": r2,
        "n_obs": float(n_obs),
    }


def deflated_sharpe_ratio(
    observed_sharpe: float,
    n_obs: int,
    num_trials: int,
    *,
    skew: float = 0.0,
    kurtosis: float = 3.0,
    sr_benchmark: float = 0.0,
) -> float:
    """Compute Bailey & Lopez de Prado Deflated Sharpe Ratio probability in [0, 1].

    ``observed_sharpe`` and ``sr_benchmark`` are annualized Sharpe ratios.
    """
    if n_obs < 2 or num_trials < 1:
        raise ValueError("n_obs >= 2 and num_trials >= 1 are required")
    sr_daily = observed_sharpe / np.sqrt(252.0)
    bench_daily = sr_benchmark / np.sqrt(252.0)
    if num_trials == 1:
        sr_star = bench_daily
    else:
        euler_gamma = 0.5772156649015329
        z1 = norm.ppf(1.0 - 1.0 / num_trials)
        z2 = norm.ppf(1.0 - 1.0 / (num_trials * np.e))
        sr_star = bench_daily + ((1.0 - euler_gamma) * z1 + euler_gamma * z2) / np.sqrt(
            n_obs
        )
    denom_inner = 1.0 - skew * sr_daily + ((kurtosis - 1.0) / 4.0) * (sr_daily**2)
    if denom_inner <= 0:
        return 0.0
    z = (sr_daily - sr_star) * np.sqrt(n_obs - 1) / np.sqrt(denom_inner)
    return float(norm.cdf(z))


def run_rebalance_grid(
    preds: pd.DataFrame,
    targets: pd.DataFrame,
    *,
    top_k: int = 50,
    rebalance_freqs: tuple[Literal["daily", "weekly", "biweekly", "monthly"], ...] = (
        "daily",
        "weekly",
        "biweekly",
        "monthly",
    ),
    buffer_ks: tuple[int, ...] = (50, 150),
    no_trade_bands: tuple[float, ...] = (0.0, 0.05),
    min_holding_days_list: tuple[int, ...] = (1, 3),
) -> pd.DataFrame:
    """Sweep rebalance frequency x buffer x no-trade band x min holding days."""
    rows: list[dict[str, object]] = []
    for freq in rebalance_freqs:
        for buf_k in buffer_ks:
            if buf_k < top_k:
                continue
            for band in no_trade_bands:
                for min_hold in min_holding_days_list:
                    res = evaluate_buffered_portfolio(
                        preds,
                        targets,
                        top_k=top_k,
                        buffer_k=buf_k,
                        rebalance_freq=freq,
                        no_trade_band=band,
                        min_holding_days=min_hold,
                    )
                    rows.append(
                        {
                            "rebalance_freq": freq,
                            "buffer_k": buf_k,
                            "no_trade_band": band,
                            "min_holding_days": min_hold,
                            **res,
                        }
                    )
    out = pd.DataFrame(rows)
    if not out.empty:
        out = out.sort_values(
            "net_sharpe", ascending=False, kind="mergesort"
        ).reset_index(drop=True)
    return out


def evaluate_three_lens_diagnostic(
    predictions: pd.DataFrame,
    targets: pd.DataFrame,
    bench_weights: pd.DataFrame,
    *,
    industry_df: pd.DataFrame | None = None,
    mcap_df: pd.DataFrame | None = None,
    ie_config: IndexEnhancementConfig | None = None,
    futures_returns: pd.Series | None = None,
    futures_basis_annual: float = 0.0,
    top_k: int = 50,
    buffer_k: int = 150,
) -> dict[str, dict[str, float]]:
    """Run Pure Long -> Index Enhancement -> Market Neutral diagnostic ladder."""
    pure_long = evaluate_buffered_portfolio(
        predictions, targets, top_k=top_k, buffer_k=buffer_k
    )
    index_enh = evaluate_index_enhancement_backtest(
        predictions,
        targets,
        bench_weights,
        industry_df=industry_df,
        mcap_df=mcap_df,
        config=ie_config,
    )
    out: dict[str, dict[str, float]] = {
        "pure_long": pure_long,
        "index_enhancement": index_enh,
    }
    if futures_returns is not None and not futures_returns.empty:
        # Approximate market-neutral leg using excess return over matched futures + basis drag
        daily_basis = futures_basis_annual / 252.0
        excess_ann = index_enh["excess_annualized_return"] - futures_basis_annual
        te = index_enh["tracking_error"]
        neutral_sharpe = (
            (excess_ann / te) if np.isfinite(te) and te > 0 else float("nan")
        )
        out["market_neutral"] = {
            "annualized_return": float(excess_ann),
            "daily_basis_cost": float(daily_basis),
            "net_sharpe": float(neutral_sharpe),
            "tracking_error": float(te),
        }
    return out


def evaluate_l2_incremental_ic(
    base_preds: pd.DataFrame,
    full_preds: pd.DataFrame,
    targets: pd.DataFrame,
) -> dict[str, float]:
    """Compare base vs base+L2 predictions using low-variance paired daily RankIC."""
    base_ic = evaluate_stratified_ic(base_preds, targets)["All-A"]
    full_ic = evaluate_stratified_ic(full_preds, targets)["All-A"]
    merged = (
        base_preds[_KEYS + ["score"]]
        .rename(columns={"score": "base"})
        .merge(
            full_preds[_KEYS + ["score"]].rename(columns={"score": "full"}),
            on=_KEYS,
            how="inner",
        )
        .merge(targets[_KEYS + ["target"]], on=_KEYS, how="inner")
    )
    merged["date"] = pd.to_datetime(merged["date"])
    diffs: list[float] = []
    for _, day in merged.groupby("date", sort=True):
        if len(day) < 5:
            continue
        ic_b = day["base"].corr(day["target"], method="spearman")
        ic_f = day["full"].corr(day["target"], method="spearman")
        if pd.notna(ic_b) and pd.notna(ic_f):
            diffs.append(float(ic_f - ic_b))
    mean_diff = float(np.mean(diffs)) if diffs else float("nan")
    std_diff = float(np.std(diffs, ddof=1)) if len(diffs) > 1 else float("nan")
    t_diff = (
        mean_diff / (std_diff / np.sqrt(len(diffs)))
        if np.isfinite(std_diff) and std_diff > 0
        else float("nan")
    )
    return {
        "base_rank_ic": base_ic["rank_ic"],
        "full_rank_ic": full_ic["rank_ic"],
        "delta_rank_ic": mean_diff,
        "delta_t_stat": float(t_diff),
        "n_dates": float(len(diffs)),
    }


def evaluate_prediction_coverage(
    scores_df: pd.DataFrame,
    targets_df: pd.DataFrame,
    *,
    score_col: str = "score",
    target_col: str = "target",
) -> dict[str, float]:
    """Report post-hoc label coverage without re-ranking or mutating scores."""
    if scores_df.empty:
        return {
            "total_predictions": 0.0,
            "evaluable_predictions": 0.0,
            "coverage": 0.0,
        }
    scores_clean = scores_df[[*_KEYS, score_col]].copy()
    scores_clean["date"] = pd.to_datetime(scores_clean["date"])
    valid_scores = scores_clean.loc[
        pd.to_numeric(scores_clean[score_col], errors="coerce").notna()
    ]
    total = len(valid_scores)
    if total == 0 or targets_df.empty:
        return {
            "total_predictions": float(total),
            "evaluable_predictions": 0.0,
            "coverage": 0.0,
        }
    t_clean = targets_df[[*_KEYS, target_col]].copy()
    t_clean["date"] = pd.to_datetime(t_clean["date"])
    t_clean[target_col] = pd.to_numeric(t_clean[target_col], errors="coerce")
    t_clean = t_clean.dropna(subset=[target_col])
    joined = valid_scores.merge(t_clean, on=_KEYS, how="inner")
    evaluable = len(joined)
    return {
        "total_predictions": float(total),
        "evaluable_predictions": float(evaluable),
        "coverage": float(evaluable / total),
    }


def compare_paired_dates(
    series_a: pd.Series,
    series_b: pd.Series,
    *,
    block_bootstrap: bool = True,
    block_size: int = 20,
    n_boot: int = 500,
    random_state: int = 7,
) -> dict[str, float]:
    """Compare two daily return/IC series on paired common dates and report coverage."""
    a = series_a.dropna()
    b = series_b.dropna()
    common = a.index.intersection(b.index)
    a_only = a.index.difference(b.index)
    b_only = b.index.difference(a.index)
    n_common = len(common)
    if n_common == 0:
        return {
            "n_common_dates": 0.0,
            "n_a_only_dates": float(len(a_only)),
            "n_b_only_dates": float(len(b_only)),
            "mean_diff": float("nan"),
            "t_stat": float("nan"),
            "bootstrap_p_value": float("nan"),
            "ci_low": float("nan"),
            "ci_high": float("nan"),
        }
    diff = (a.loc[common].astype(float) - b.loc[common].astype(float)).to_numpy()
    mean_diff = float(np.mean(diff))
    std_diff = float(np.std(diff, ddof=1)) if n_common > 1 else 0.0
    t_stat = (
        float(mean_diff / (std_diff / np.sqrt(n_common)))
        if std_diff > 0
        else float("nan")
    )
    ci_low = float("nan")
    ci_high = float("nan")
    p_val = float("nan")
    if block_bootstrap and n_common >= 2:
        rng = np.random.default_rng(random_state)
        bsize = max(1, min(int(block_size), n_common))
        n_blocks = int(np.ceil(n_common / bsize))
        boot_means = np.empty(n_boot, dtype=np.float64)
        for i in range(n_boot):
            starts = rng.integers(0, n_common, size=n_blocks)
            idx = np.concatenate(
                [(np.arange(s, s + bsize) % n_common) for s in starts]
            )[:n_common]
            boot_means[i] = float(np.mean(diff[idx]))
        ci_low = float(np.percentile(boot_means, 2.5))
        ci_high = float(np.percentile(boot_means, 97.5))
        centered = boot_means - float(np.mean(boot_means))
        p_val = float(np.mean(np.abs(centered) >= abs(mean_diff)))
    return {
        "n_common_dates": float(n_common),
        "n_a_only_dates": float(len(a_only)),
        "n_b_only_dates": float(len(b_only)),
        "mean_diff": mean_diff,
        "t_stat": t_stat,
        "bootstrap_p_value": p_val,
        "ci_low": ci_low,
        "ci_high": ci_high,
    }


def compute_quantile_buckets(
    scores_df: pd.DataFrame,
    targets_df: pd.DataFrame,
    *,
    quantiles: tuple[float, ...] = (0.01, 0.05, 0.10),
    score_col: str = "score",
    target_col: str = "target",
) -> dict[str, float]:
    """Compute top-1%/5%/10% bucket mean returns and RankIC over paired rows."""
    merged = scores_df[[*_KEYS, score_col]].merge(
        targets_df[[*_KEYS, target_col]], on=_KEYS, how="inner"
    )
    merged[score_col] = pd.to_numeric(merged[score_col], errors="coerce")
    merged[target_col] = pd.to_numeric(merged[target_col], errors="coerce")
    merged = merged.dropna(subset=[score_col, target_col])
    out: dict[str, float] = {}
    if merged.empty:
        for q in quantiles:
            out[f"top_{int(round(q * 100))}pct_mean_return"] = float("nan")
        out["rank_ic"] = float("nan")
        return out
    ic_vals: list[float] = []
    bucket_rets: dict[float, list[float]] = {q: [] for q in quantiles}
    for _, grp in merged.groupby("date"):
        if (
            len(grp) >= 2
            and grp[score_col].nunique() > 1
            and grp[target_col].nunique() > 1
        ):
            ic_vals.append(
                float(grp[score_col].corr(grp[target_col], method="spearman"))
            )
        ordered = grp.sort_values(score_col, ascending=False)
        for q in quantiles:
            k = max(1, int(np.floor(len(ordered) * q)))
            bucket_rets[q].append(float(ordered.iloc[:k][target_col].mean()))
    for q in quantiles:
        label = f"top_{int(round(q * 100))}pct_mean_return"
        out[label] = float(np.mean(bucket_rets[q])) if bucket_rets[q] else float("nan")
    out["rank_ic"] = float(np.mean(ic_vals)) if ic_vals else float("nan")
    return out


def compute_portfolio_diagnostics(
    weights_history: list[dict],
    *,
    gross_nav: pd.Series | None = None,
    net_nav: pd.Series | None = None,
    benchmark_nav: pd.Series | None = None,
) -> dict[str, float]:
    """Compute retention, turnover, gross-vs-net gap, and relative drawdown."""
    retentions: list[float] = []
    prev_names: set[str] = set()
    for step in weights_history:
        cur_names = {t for t, w in step.get("weights", {}).items() if float(w) > 0}
        if prev_names:
            retentions.append(len(prev_names & cur_names) / len(prev_names))
        prev_names = cur_names
    out: dict[str, float] = {
        "mean_retention": float(np.mean(retentions)) if retentions else float("nan"),
        "mean_oneway_turnover": turnover_from_results(weights_history),
    }
    if gross_nav is not None and net_nav is not None:
        g_ret = gross_nav.pct_change().dropna()
        n_ret = net_nav.pct_change().dropna()
        g_sum = summarize_return_series(g_ret)
        n_sum = summarize_return_series(n_ret)
        out["gross_minus_net_ann_return"] = float(
            g_sum["annualized_return"] - n_sum["annualized_return"]
        )
    if net_nav is not None and benchmark_nav is not None:
        common = net_nav.index.intersection(benchmark_nav.index)
        if len(common) >= 2:
            rel = net_nav.loc[common] / benchmark_nav.loc[common]
            out["relative_max_drawdown"] = float((rel / rel.cummax() - 1.0).min())
    return out
