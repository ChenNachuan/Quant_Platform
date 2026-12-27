#!/usr/bin/env python3
"""Unified, architecture-compliant TransAlpha evaluation CLI.

All canonical market/reference/futures reads go through ``data.data_api.DataAPI``.
All metrics reuse ``research.backtest_metrics`` and ``research.labeling``.
Outputs and optional charts are written under ``$QUANT_DATA_ROOT/experiments/{id}``
(or ``--plot-dir`` when explicitly specified) with zero hardcoded user paths.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from core.config import get_data_root  # noqa: E402
from data.data_api import DataAPI, get_api  # noqa: E402
from research.backtest_metrics import (  # noqa: E402
    compute_ic_decay,
    deflated_sharpe_ratio,
    evaluate_buffered_portfolio,
    evaluate_index_enhancement_backtest,
    evaluate_prediction_coverage,
    evaluate_pure_alpha_ic,
    evaluate_stratified_ic,
    run_rebalance_grid,
    summarize_return_series,
)
from research.labeling import forward_open_return  # noqa: E402


def _write_experiment_json(
    root: Path, experiment_id: str, metrics: dict, config: dict
) -> Path:
    from datetime import datetime, timezone

    out_dir = root / "experiments" / experiment_id
    out_dir.mkdir(parents=True, exist_ok=True)
    payload = {**metrics, "created_at": datetime.now(timezone.utc).isoformat()}
    (out_dir / "metrics.json").write_text(
        json.dumps(payload, indent=2, sort_keys=True, default=str), encoding="utf-8"
    )
    (out_dir / "config.json").write_text(
        json.dumps(config, indent=2, sort_keys=True, default=str), encoding="utf-8"
    )
    return out_dir


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

_VARIANT_CACHE = {
    "lgbm": ("transalpha_step1_eval", "lgbm_preds.parquet"),
    "orig": ("transalpha_step1_eval", "trans_preds.parquet"),
    "p3": ("transalpha_p3_eval", "p3_preds.parquet"),
    "wf_p1": ("transalpha_stage1_wf", "wf_p1_preds.parquet"),
    "full_32f": ("transalpha_stage4_full32f", "full32f_preds.parquet"),
}
_VARIANT_LABELS = {
    "lgbm": ("LightGBM", "#d62728"),
    "orig": ("TransAlpha Orig", "#1f77b4"),
    "p3": ("TransAlpha P3 (16f)", "#2ca02c"),
    "wf_p1": ("Stage 1 WF_P1 (16f)", "#ff7f0e"),
    "full_32f": ("Stage 4 full_32f (AMQI)", "#9467bd"),
}


def _load_preds(root: Path, variant: str) -> pd.DataFrame:
    exp_dir, fname = _VARIANT_CACHE[variant]
    path = root / "experiments" / exp_dir / fname
    if not path.exists():
        raise FileNotFoundError(f"Cached predictions not found for {variant!r}: {path}")
    df = pd.read_parquet(path)
    df["date"] = pd.to_datetime(df["date"])
    return df


def _load_stock_targets(api: DataAPI, start: str, end: str) -> pd.DataFrame:
    df = api.query(
        f"""
        SELECT trade_date AS date, ticker, open, adjfactor
        FROM asset.cn_stock_bars_daily
        WHERE trade_date >= DATE '{start}' AND trade_date <= DATE '{end}'
        ORDER BY trade_date, ticker
        """
    )
    df["date"] = pd.to_datetime(df["date"])
    df["target"] = forward_open_return(df, horizon=1)
    return df[["date", "ticker", "open", "target"]].dropna(subset=["target"])


def _load_futures_ret(api: DataAPI, sym: str, start: str, end: str) -> pd.Series:
    df = api.query(
        f"""
        SELECT trade_date AS date, open
        FROM asset.cn_futures_continuous
        WHERE dominant_contract LIKE '{sym}%'
          AND trade_date >= DATE '{start}' AND trade_date <= DATE '{end}'
        ORDER BY trade_date
        """
    )
    if df.empty:
        raise ValueError(f"No futures continuous rows found for {sym!r}")
    df["date"] = pd.to_datetime(df["date"])
    op = pd.to_numeric(df["open"], errors="coerce")
    ret = op.shift(-2) / op.shift(-1) - 1.0
    return pd.Series(ret.to_numpy(), index=df["date"], name=f"{sym}_ret").dropna()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Unified TransAlpha evaluation via DataAPI"
    )
    parser.add_argument("--experiment-id", required=True)
    parser.add_argument(
        "--variants",
        nargs="+",
        choices=tuple(_VARIANT_CACHE),
        default=["orig", "wf_p1"],
    )
    parser.add_argument("--start", default="2024-01-01")
    parser.add_argument("--end", default="2026-11-27")
    parser.add_argument("--plot-dir", type=Path, default=None)
    parser.add_argument("--plot-prefix", default=None)
    parser.add_argument("--num-trials", type=int, default=1)
    args = parser.parse_args(argv)

    root = get_data_root()
    api = get_api()
    api.register_views()

    preds_map = {v: _load_preds(root, v) for v in args.variants}
    common_dates = sorted(
        set.intersection(*(set(df["date"]) for df in preds_map.values()))
    )
    if not common_dates:
        raise ValueError("No overlapping OOS dates across selected variants")
    d_start = max(pd.Timestamp(args.start), common_dates[0]).strftime("%Y-%m-%d")
    d_end = min(pd.Timestamp(args.end), common_dates[-1]).strftime("%Y-%m-%d")
    aligned = {
        v: df.loc[df["date"].between(d_start, d_end)].copy()
        for v, df in preds_map.items()
    }
    n_oos = int(next(iter(aligned.values()))["date"].nunique())
    logger.info(
        "Evaluating %s across %d OOS dates (%s -> %s)",
        args.variants,
        n_oos,
        d_start,
        d_end,
    )

    bars_targets = _load_stock_targets(api, d_start, d_end)
    targets = bars_targets[["date", "ticker", "target"]].copy()
    mcap_oos = api.load_factor("ln_market_cap", start=d_start, end=d_end)
    mcap_oos["date"] = pd.to_datetime(mcap_oos["date"])
    ind_static = (
        api.query(
            "SELECT DISTINCT ticker, industry_l1 AS industry FROM asset.cn_stock_industry"
        )
        .dropna()
        .drop_duplicates("ticker")
    )
    ind_panel = targets[["date", "ticker"]].merge(ind_static, on="ticker", how="left")
    index_weights = api.query(
        f"""
        SELECT trade_date AS date, ticker, index_code, weight
        FROM asset.cn_stock_index_weights
        WHERE trade_date >= DATE '{int(d_start[:4]) - 1}-01-01'
          AND trade_date <= DATE '{d_end}'
        """
    )
    index_weights["date"] = pd.to_datetime(index_weights["date"])

    # 1. IC + Pure Alpha IC
    ic_summary: dict[str, dict[str, object]] = {}
    decay_summary: dict[str, list[dict[str, float]]] = {}
    for v in args.variants:
        label, _ = _VARIANT_LABELS[v]
        raw_ic = evaluate_stratified_ic(aligned[v], targets)["All-A"]
        pure_ic = evaluate_pure_alpha_ic(
            aligned[v],
            targets,
            industry_df=ind_panel,
            mcap_df=mcap_oos,
            index_weights=index_weights,
        )
        ic_summary[label] = {
            "raw_all_a": raw_ic,
            "coverage": evaluate_prediction_coverage(aligned[v], targets),
            "pure_all_a": pure_ic["All-A"],
            "pure_by_year": {
                yr: data["All-A"]
                for yr, data in pure_ic["by_year"].items()  # type: ignore[union-attr]
            },
        }
        decay_summary[label] = compute_ic_decay(
            aligned[v],
            bars_targets[["date", "ticker", "open"]],
            horizons=(1, 2, 3, 5, 10, 20),
        ).to_dict(orient="records")

    # 2. Pure Long + Grid
    primary_v = args.variants[-1]
    common_bench = aligned[primary_v][["date", "ticker"]].merge(
        targets, on=["date", "ticker"], how="inner"
    )
    bench_daily = common_bench.groupby("date", sort=True)["target"].mean().dropna()
    bench_stats = summarize_return_series(bench_daily)

    pure_long_summary: dict[str, dict[str, float]] = {}
    pure_long_curves: dict[str, pd.Series] = {}
    for freq in ("daily", "biweekly"):
        for v in args.variants:
            label, _ = _VARIANT_LABELS[v]
            key = f"{label} ({freq} Buf-50/150)"
            m, df_s = evaluate_buffered_portfolio(
                aligned[v],
                targets,
                top_k=50,
                buffer_k=150,
                rebalance_freq=freq,
                return_series=True,
            )
            df_s = df_s.set_index("date").sort_index()
            ex = df_s["net_ret"].reindex(bench_daily.index).fillna(0.0) - bench_daily
            cum_a = ((1.0 + ex).cumprod() - 1.0) * 100.0
            pure_long_summary[key] = {**m, "cum_alpha_pct": float(cum_a.iloc[-1])}
            pure_long_curves[key] = cum_a

    freqs: tuple = ("daily", "weekly", "biweekly", "monthly")
    primary_grid = run_rebalance_grid(
        aligned[primary_v],
        targets,
        top_k=50,
        rebalance_freqs=freqs,
        buffer_ks=(50, 150),
        no_trade_bands=(0.0,),
        min_holding_days_list=(1,),
    )

    # 3. IE + Real Futures Market Neutral
    ie_summary: dict[str, dict[str, dict[str, float]]] = {}
    mn_summary: dict[str, dict[str, dict[str, float]]] = {}
    ie_curves: dict[str, dict[str, pd.Series]] = {}
    mn_curves: dict[str, dict[str, pd.Series]] = {}
    for code, fut_sym, title in (
        ("000300.SH", "IF", "CSI 300 / IF"),
        ("000905.SH", "IC", "CSI 500 / IC"),
        ("000852.SH", "IM", "CSI 1000 / IM"),
    ):
        bw_sub = index_weights.loc[index_weights["index_code"] == code].copy()
        fut_ret = _load_futures_ret(api, fut_sym, d_start, d_end)
        ie_summary[title], mn_summary[title] = {}, {}
        ie_curves[title], mn_curves[title] = {}, {}
        for v in args.variants:
            label, _ = _VARIANT_LABELS[v]
            m, df_s = evaluate_index_enhancement_backtest(
                aligned[v],
                targets,
                bw_sub,
                industry_df=ind_static,
                mcap_df=mcap_oos,
                return_series=True,
            )
            df_s = df_s.set_index("date").sort_index()
            ie_summary[title][label] = m
            ie_curves[title][label] = (
                (1.0 + df_s["excess_ret"]).cumprod() - 1.0
            ) * 100.0
            common_idx = df_s.index.intersection(fut_ret.index)
            mn_r = df_s.loc[common_idx, "port_net_ret"] - fut_ret.loc[common_idx]
            mn_summary[title][label] = summarize_return_series(mn_r)
            mn_curves[title][label] = (1.0 + mn_r).cumprod()

    plot_dir = args.plot_dir or (root / "experiments" / args.experiment_id)
    prefix = args.plot_prefix or args.experiment_id
    _render_charts(
        plot_dir,
        prefix,
        args.variants,
        pure_long_curves,
        pure_long_summary,
        primary_grid,
        bench_stats,
        ie_curves,
        ie_summary,
        mn_curves,
        mn_summary,
    )

    primary_label = _VARIANT_LABELS[primary_v][0]
    best_sr = float(
        pure_long_summary[f"{primary_label} (biweekly Buf-50/150)"]["net_sharpe"]
    )
    report = {
        "n_oos_dates": n_oos,
        "date_range": [d_start, d_end],
        "all_a_ew_benchmark": bench_stats,
        "ic_summary": ic_summary,
        "ic_decay": decay_summary,
        "pure_long_summary": pure_long_summary,
        "primary_rebalance_grid": primary_grid.to_dict(orient="records"),
        "primary_biweekly_dsr": deflated_sharpe_ratio(
            best_sr, n_obs=n_oos, num_trials=args.num_trials
        ),
        "index_enhancement": ie_summary,
        "real_futures_market_neutral": mn_summary,
    }
    out_path = _write_experiment_json(
        root,
        args.experiment_id,
        report,
        {"variants": args.variants, "num_trials": args.num_trials},
    )
    logger.info("Saved evaluation report -> %s (charts -> %s)", out_path, plot_dir)
    print(json.dumps(report, indent=2, default=str))


def _render_charts(
    plot_dir: Path,
    prefix: str,
    variants: list[str],
    pure_long_curves: dict[str, pd.Series],
    pure_long_summary: dict[str, dict[str, float]],
    primary_grid: pd.DataFrame,
    bench_stats: dict[str, float],
    ie_curves: dict[str, dict[str, pd.Series]],
    ie_summary: dict[str, dict[str, dict[str, float]]],
    mn_curves: dict[str, dict[str, pd.Series]],
    mn_summary: dict[str, dict[str, dict[str, float]]],
) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plot_dir.mkdir(parents=True, exist_ok=True)
    primary_label, primary_color = _VARIANT_LABELS[variants[-1]]

    # Chart 1: Pure Long + Rebalance Grid
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15, 5.6), dpi=160)
    for freq, ls in (("daily", "--"), ("biweekly", "-")):
        for v in variants:
            label, color = _VARIANT_LABELS[v]
            key = f"{label} ({freq} Buf-50/150)"
            m = pure_long_summary[key]
            ax1.plot(
                pure_long_curves[key].index,
                pure_long_curves[key].values,
                label=f"{key} ({m['net_annualized_return'] * 100:+.1f}%/yr, SR {m['net_sharpe']:.2f})",
                color=color,
                linestyle=ls,
                linewidth=1.9 if freq == "biweekly" else 1.3,
            )
    ax1.axhline(0.0, color="#555555", linestyle=":", linewidth=1.0)
    ax1.set_title("Pure Long Cum Net Alpha vs All-A EW (%)")
    ax1.set_ylabel("Cum Excess Return (%)")
    ax1.grid(alpha=0.25)
    ax1.legend(fontsize=8)

    freqs = ["daily", "weekly", "biweekly", "monthly"]
    x = np.arange(len(freqs))
    w = 0.35

    def _vals(df: pd.DataFrame, bk: int) -> list[float]:
        sub = df.loc[df["buffer_k"] == bk].set_index("rebalance_freq")
        return [
            float(sub.loc[f, "net_sharpe"]) if f in sub.index else np.nan for f in freqs
        ]

    ax2.bar(
        x - w / 2,
        _vals(primary_grid, 50),
        width=w,
        alpha=0.55,
        color=primary_color,
        label=f"{primary_label} Top-50",
    )
    ax2.bar(
        x + w / 2,
        _vals(primary_grid, 150),
        width=w,
        color=primary_color,
        label=f"{primary_label} Buf-50/150",
    )
    ax2.axhline(0.0, color="#555555", linestyle="--", linewidth=1.0)
    ax2.axhline(
        bench_stats["sharpe"],
        color="#333333",
        linestyle=":",
        linewidth=1.3,
        label=f"All-A EW ({bench_stats['sharpe']:.3f})",
    )
    ax2.set_xticks(x)
    ax2.set_xticklabels(freqs)
    ax2.set_title(f"{primary_label} Net Sharpe by Rebalance Freq")
    ax2.set_ylabel("Annualized Net Sharpe")
    ax2.grid(axis="y", alpha=0.25)
    ax2.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(plot_dir / f"{prefix}_pure_long.png", bbox_inches="tight")
    plt.close(fig)

    # Chart 2: IE + Real Futures Market Neutral
    fig, axes = plt.subplots(3, 2, figsize=(15, 12.5), dpi=160)
    for row_idx, title in enumerate(("CSI 300 / IF", "CSI 500 / IC", "CSI 1000 / IM")):
        ax_ie, ax_mn = axes[row_idx]
        for v in variants:
            label, color = _VARIANT_LABELS[v]
            m = ie_summary[title][label]
            ax_ie.plot(
                ie_curves[title][label].index,
                ie_curves[title][label].values,
                label=f"{label} ({m['excess_annualized_return'] * 100:+.2f}%/yr, IR {m['information_ratio']:+.2f}, TE {m['tracking_error'] * 100:.2f}%)",
                color=color,
                linewidth=1.9 if v == variants[-1] else 1.4,
            )
            st = mn_summary[title][label]
            ax_mn.plot(
                mn_curves[title][label].index,
                mn_curves[title][label].values,
                label=f"{label} ({st['annualized_return'] * 100:+.2f}%/yr, SR {st['sharpe']:+.2f})",
                color=color,
                linewidth=1.9 if v == variants[-1] else 1.4,
            )
        ax_ie.axhline(0.0, color="#555555", linestyle=":", linewidth=1.0)
        ax_ie.set_title(f"{title}: IE Cum Net Excess Alpha vs Spot (%)")
        ax_ie.set_ylabel("Cum Excess (%)")
        ax_ie.grid(alpha=0.25)
        ax_ie.legend(fontsize=8)

        ax_mn.axhline(1.0, color="#555555", linestyle=":", linewidth=1.0)
        ax_mn.set_title(f"{title}: Real Futures-Hedged Market Neutral Net NAV")
        ax_mn.set_ylabel("Neutral NAV")
        ax_mn.grid(alpha=0.25)
        ax_mn.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(plot_dir / f"{prefix}_ie_neutral.png", bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    main()
