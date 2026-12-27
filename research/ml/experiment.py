"""Experiment manifest freezing, non-overwriting run storage, and holdout guard."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
from typing import Any, Literal
import uuid

import numpy as np
import pandas as pd

from data.storage_ops import FileLock

SplitTag = Literal["dev", "holdout"]

ACTUAL_FILL_COLUMNS: tuple[str, ...] = (
    "decision_date",
    "fill_date",
    "ticker",
    "side",
    "shares",
    "price",
    "fee",
    "status",
)
_EXECUTED_STATUSES = frozenset({"FILLED", "PARTIAL", "PARTIAL_FILLED"})


def resolve_git_commit() -> str:
    """Return the current repository short Git SHA, or ``'unknown'`` if unavailable."""
    repo_root = Path(__file__).resolve().parents[2]
    try:
        out = subprocess.check_output(
            ["git", "-C", str(repo_root), "rev-parse", "--short", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
            timeout=5,
        ).strip()
        return out or "unknown"
    except Exception:
        return "unknown"


def compute_data_snapshot_digest(
    panel: pd.DataFrame,
    bars: pd.DataFrame,
    features: tuple[str, ...] | list[str],
    *,
    include_labels: bool = True,
) -> str:
    """Compute a deterministic SHA-256 fingerprint for the experiment data snapshot."""
    h = hashlib.sha256()
    extra = ["target", "label_available_at"] if include_labels else []
    p_cols = [c for c in ("date", "ticker", *features, *extra) if c in panel.columns]
    p_sub = panel[p_cols].copy()
    if "date" in p_sub.columns:
        p_sub["date"] = pd.to_datetime(p_sub["date"]).astype(str)
    if "label_available_at" in p_sub.columns:
        p_sub["label_available_at"] = pd.to_datetime(
            p_sub["label_available_at"], errors="coerce"
        ).astype(str)
    if not p_sub.empty and {"date", "ticker"}.issubset(p_sub.columns):
        p_sub = p_sub.sort_values(["date", "ticker"], kind="mergesort")
    h.update(p_sub.to_csv(index=False).encode("utf-8"))
    b_cols = [
        c for c in ("date", "ticker", "open", "close", "volume") if c in bars.columns
    ]
    b_sub = bars[b_cols].copy()
    if "date" in b_sub.columns:
        b_sub["date"] = pd.to_datetime(b_sub["date"]).astype(str)
    if not b_sub.empty and {"date", "ticker"}.issubset(b_sub.columns):
        b_sub = b_sub.sort_values(["date", "ticker"], kind="mergesort")
    h.update(b_sub.to_csv(index=False).encode("utf-8"))
    return f"sha256:{h.hexdigest()[:16]}"


def fee_model_cost_dict(fee_model=None) -> dict[str, float]:
    """Serialize actual :class:`FeeModel` rates for manifest provenance."""
    if fee_model is None:
        from execution.fee_model import FeeModel

        fee_model = FeeModel()
    return {
        "commission_rate": float(fee_model.COMMISSION_RATE),
        "commission_min": float(fee_model.COMMISSION_MIN),
        "stamp_tax_rate": float(fee_model.STAMP_TAX_RATE),
        "transfer_fee_rate": float(fee_model.TRANSFER_FEE_RATE),
        "slippage_rate": float(fee_model.SLIPPAGE_RATE),
    }


def extract_actual_fills(
    bt_results: list[dict[str, Any]],
    *,
    fee_model=None,
) -> pd.DataFrame:
    """Extract only executed fills using outer step fill_date and real settlement fees."""
    rows: list[dict[str, Any]] = []
    for step in bt_results:
        decision_date = str(step.get("date", ""))
        step_fill_date = step.get("fill_date")
        for raw in step.get("fills", []):
            rec = (
                dict(raw)
                if isinstance(raw, dict)
                else dict(getattr(raw, "__dict__", {}))
            )
            status = str(rec.get("status", "FILLED")).upper()
            if status not in _EXECUTED_STATUSES:
                continue
            shares = float(rec.get("filled_shares", rec.get("shares", 0.0)) or 0.0)
            if shares <= 0:
                continue
            price = float(rec.get("fill_price", rec.get("price", 0.0)) or 0.0)
            side = str(rec.get("side", "")).upper()
            ticker = str(rec.get("ticker", ""))
            raw_fee = rec.get("fee", rec.get("commission", rec.get("total_cost")))
            if raw_fee is not None:
                fee = float(raw_fee)
            elif fee_model is not None and price > 0 and shares > 0:
                fee = float(fee_model.compute(side, price, int(shares), ticker))
            else:
                raise ValueError(
                    f"Executed fill for {ticker!r} is missing settlement fee and no fee_model provided"
                )
            fill_date = str(
                step_fill_date
                or rec.get("fill_date")
                or rec.get("date")
                or decision_date
            )
            rows.append(
                {
                    "decision_date": decision_date,
                    "fill_date": fill_date,
                    "ticker": ticker,
                    "side": side,
                    "shares": shares,
                    "price": price,
                    "fee": fee,
                    "status": status,
                }
            )
    if not rows:
        return pd.DataFrame(columns=list(ACTUAL_FILL_COLUMNS))
    return pd.DataFrame(rows, columns=list(ACTUAL_FILL_COLUMNS))


@dataclass(frozen=True)
class ExperimentManifest:
    """Frozen immutable descriptor of an experiment configuration and data snapshot."""

    commit: str
    universe_asof: str
    features: tuple[str, ...]
    data_version: str
    folds: dict[str, Any]
    label: str
    costs: dict[str, Any]
    seeds: tuple[int, ...]
    model_name: str
    feature_family: str
    architecture_preset: str
    effective_config: dict[str, Any]
    split_tag: SplitTag = "dev"
    created_at: str = ""

    def digest(self) -> str:
        payload = asdict(self)
        payload.pop("created_at", None)
        encoded = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()[:12]


def freeze_manifest(
    *,
    commit: str,
    universe_asof: str,
    features: tuple[str, ...] | list[str],
    data_version: str,
    folds: dict[str, Any],
    label: str,
    costs: dict[str, Any],
    seeds: tuple[int, ...] | list[int],
    model_name: str,
    feature_family: str,
    architecture_preset: str,
    effective_config: dict[str, Any],
    split_tag: SplitTag = "dev",
) -> ExperimentManifest:
    """Create a frozen :class:`ExperimentManifest` with a UTC creation timestamp."""
    if split_tag not in ("dev", "holdout"):
        raise ValueError("split_tag must be 'dev' or 'holdout'")
    return ExperimentManifest(
        commit=str(commit),
        universe_asof=str(universe_asof),
        features=tuple(str(f) for f in features),
        data_version=str(data_version),
        folds=dict(folds),
        label=str(label),
        costs=dict(costs),
        seeds=tuple(int(s) for s in seeds),
        model_name=str(model_name),
        feature_family=str(feature_family),
        architecture_preset=str(architecture_preset),
        effective_config=dict(effective_config),
        split_tag=split_tag,
        created_at=datetime.now(timezone.utc).isoformat(),
    )


def new_run_id(manifest: ExperimentManifest, model: str, family: str) -> str:
    """Generate a unique non-overwriting run identifier for an experiment replay."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    nonce = uuid.uuid4().hex[:8]
    return f"{model}_{family}_{manifest.digest()}_{ts}_{nonce}"


def save_experiment_run(
    store_dir: str | Path,
    run_id: str,
    manifest: ExperimentManifest,
    effective_config: dict[str, Any],
    scores: pd.DataFrame,
    fills: pd.DataFrame,
    nav: pd.Series,
    diagnostics: dict[str, Any],
) -> Path:
    """Persist run artifacts under ``store_dir / run_id`` without overwriting."""
    root = Path(store_dir)
    run_dir = root / run_id
    if run_dir.exists():
        raise FileExistsError(
            f"Run directory {run_dir} already exists; refusing to overwrite."
        )
    run_dir.mkdir(parents=True, exist_ok=False)
    (run_dir / "manifest.json").write_text(
        json.dumps(asdict(manifest), indent=2, sort_keys=True, default=str),
        encoding="utf-8",
    )
    (run_dir / "effective_config.json").write_text(
        json.dumps(effective_config, indent=2, sort_keys=True, default=str),
        encoding="utf-8",
    )
    (run_dir / "diagnostics.json").write_text(
        json.dumps(diagnostics, indent=2, sort_keys=True, default=str),
        encoding="utf-8",
    )
    scores.to_parquet(run_dir / "scores.parquet", index=False)
    fills.to_parquet(run_dir / "fills.parquet", index=False)
    nav_df = nav.rename("nav").reset_index()
    nav_df.columns = ["date", "nav"]
    nav_df.to_parquet(run_dir / "nav.parquet", index=False)
    return run_dir


class HoldoutGuard:
    """Enforces single-evaluation discipline for frozen holdout intervals."""

    def __init__(self, store_dir: str | Path) -> None:
        self._path = Path(store_dir) / "holdout_registry.json"

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self._path.exists():
            return {}
        return json.loads(self._path.read_text(encoding="utf-8"))

    def claim_evaluation(
        self,
        holdout_id: str,
        *,
        start: str,
        end: str,
        run_id: str,
        batch_id: str | None = None,
    ) -> None:
        """Record a holdout evaluation or fail if that ID or date range was already used."""
        self._path.parent.mkdir(parents=True, exist_ok=True)
        start_iso = str(pd.Timestamp(start).date())
        end_iso = str(pd.Timestamp(end).date())
        if start_iso > end_iso:
            raise ValueError(f"Invalid holdout range: {start_iso} > {end_iso}")

        with FileLock(self._path):
            registry = self._load()
            if holdout_id in registry:
                prev = registry[holdout_id]
                raise RuntimeError(
                    f"Holdout interval {holdout_id!r} ({start_iso}..{end_iso}) was already "
                    f"evaluated by run_id={prev.get('run_id')!r}; single-evaluation guard."
                )
            for prev_id, prev in registry.items():
                p_start = str(prev.get("start", ""))
                p_end = str(prev.get("end", ""))
                if p_start and p_end and start_iso <= p_end and end_iso >= p_start:
                    raise RuntimeError(
                        f"Holdout range {start_iso}..{end_iso} overlaps frozen holdout "
                        f"{prev_id!r} ({p_start}..{p_end}, run_id={prev.get('run_id')!r}); "
                        f"single-evaluation guard."
                    )
            entry: dict[str, Any] = {
                "start": start_iso,
                "end": end_iso,
                "run_id": str(run_id),
                "run_ids": [],
                "status": "reserved",
                "reserved_at": datetime.now(timezone.utc).isoformat(),
                "evaluated_at": datetime.now(timezone.utc).isoformat(),
            }
            if batch_id is not None:
                entry["batch_id"] = str(batch_id)
            registry[holdout_id] = entry
            self._path.write_text(
                json.dumps(registry, indent=2, sort_keys=True),
                encoding="utf-8",
            )

    def get_record(self, holdout_id: str) -> dict[str, Any] | None:
        """Return the stored registry record for ``holdout_id``, if any."""
        return self._load().get(holdout_id)

    def attach_run_ids(
        self,
        holdout_id: str,
        *,
        run_id: str | None = None,
        batch_id: str | None = None,
        run_ids: list[str] | None = None,
    ) -> None:
        """Persist real batch_id/run_id/run_ids linkage onto an existing holdout entry."""
        with FileLock(self._path):
            registry = self._load()
            if holdout_id not in registry:
                raise KeyError(f"Unknown holdout_id: {holdout_id!r}")
            entry = registry[holdout_id]
            if run_id is not None:
                entry["run_id"] = str(run_id)
            if batch_id is not None:
                entry["batch_id"] = str(batch_id)
            if run_ids is not None:
                entry["run_ids"] = [str(r) for r in run_ids]
            entry["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._path.write_text(
                json.dumps(registry, indent=2, sort_keys=True),
                encoding="utf-8",
            )

    def mark_status(
        self,
        holdout_id: str,
        status: Literal["reserved", "accessed", "completed", "interrupted"],
        *,
        run_id: str | None = None,
        batch_id: str | None = None,
        run_ids: list[str] | None = None,
    ) -> None:
        """Transition an existing holdout reservation status under file lock."""
        if status not in ("reserved", "accessed", "completed", "interrupted"):
            raise ValueError(f"Unsupported holdout status: {status!r}")
        with FileLock(self._path):
            registry = self._load()
            if holdout_id not in registry:
                raise KeyError(f"Unknown holdout_id: {holdout_id!r}")
            entry = registry[holdout_id]
            entry["status"] = status
            if run_id is not None:
                entry["run_id"] = str(run_id)
            if batch_id is not None:
                entry["batch_id"] = str(batch_id)
            if run_ids is not None:
                entry["run_ids"] = [str(r) for r in run_ids]
            entry["updated_at"] = datetime.now(timezone.utc).isoformat()
            self._path.write_text(
                json.dumps(registry, indent=2, sort_keys=True),
                encoding="utf-8",
            )


def train_linear_baseline(
    panel: pd.DataFrame,
    features: list[str],
    *,
    train_end: str,
    prediction_start: str,
    l2_alpha: float = 1e-2,
    normalize_target: bool = True,
) -> pd.DataFrame:
    """Fit a ridge-regularized linear cross-sectional baseline and score OOS."""
    from research.labeling import transform_target

    work = panel.copy()
    work["date"] = pd.to_datetime(work["date"])
    train_cutoff = pd.Timestamp(train_end)
    pred_start_ts = pd.Timestamp(prediction_start)

    train_df = work.loc[work["date"] <= train_cutoff].copy()
    if "label_available_at" in train_df.columns:
        avail = pd.to_datetime(train_df["label_available_at"])
        train_df = train_df.loc[avail.notna() & (avail <= train_cutoff)]
    train_df = train_df.dropna(subset=["target"])
    if train_df.empty:
        raise ValueError("train_linear_baseline has no mature training rows")

    y_train = (
        transform_target(train_df, boundary=train_end, target_col="target")[
            "target"
        ].to_numpy(dtype=np.float64)
        if normalize_target
        else train_df["target"].to_numpy(dtype=np.float64)
    )
    x_train = (
        train_df[features]
        .apply(pd.to_numeric, errors="coerce")
        .fillna(0.0)
        .to_numpy(dtype=np.float64)
    )
    x_mean = np.mean(x_train, axis=0)
    x_centered = x_train - x_mean
    y_mean = float(np.mean(y_train))
    y_centered = y_train - y_mean
    reg = float(l2_alpha) * np.eye(len(features), dtype=np.float64)
    coef = np.linalg.solve(x_centered.T @ x_centered + reg, x_centered.T @ y_centered)
    intercept = y_mean - float(x_mean @ coef)

    pred_df = work.loc[
        work["date"] >= pred_start_ts, ["date", "ticker", *features]
    ].copy()
    x_pred = (
        pred_df[features]
        .apply(pd.to_numeric, errors="coerce")
        .fillna(0.0)
        .to_numpy(dtype=np.float64)
    )
    scores = x_pred @ coef + intercept
    return pd.DataFrame(
        {
            "date": pred_df["date"].to_numpy(),
            "ticker": pred_df["ticker"].to_numpy(),
            "score": scores,
        }
    )


def run_model_family_comparison(
    panel: pd.DataFrame,
    bars: pd.DataFrame,
    *,
    store_dir: str | Path,
    families: dict[str, list[str]],
    models: tuple[str, ...] = ("linear", "lightgbm", "transalpha"),
    train_end: str,
    val_start: str,
    val_end: str,
    test_start: str,
    test_end: str | None = None,
    seq_len: int = 20,
    d_model: int = 64,
    epochs: int = 5,
    top_k: int = 50,
    buffer_k: int = 150,
    random_state: int = 7,
    split_tag: SplitTag = "dev",
    holdout_id: str | None = None,
) -> dict[str, Any]:
    """Run an executable model x feature-family matrix with paired-date comparison."""
    guard: HoldoutGuard | None = None
    eff_holdout_id: str | None = None
    batch_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    batch_id = f"cmp_{batch_ts}_{uuid.uuid4().hex[:8]}"
    run_ids: list[str] = []
    if split_tag == "holdout":
        eff_end = test_end or str(pd.to_datetime(bars["date"]).max().date())
        eff_holdout_id = holdout_id or f"holdout_{test_start}_{eff_end}"
        guard = HoldoutGuard(store_dir)
        guard.claim_evaluation(
            eff_holdout_id,
            start=test_start,
            end=eff_end,
            run_id=batch_id,
            batch_id=batch_id,
        )
        guard.mark_status(eff_holdout_id, "accessed", batch_id=batch_id)

    try:
        from execution.broker import SimBroker
        from execution.fee_model import FeeModel
        from research.backtest_metrics import (
            compare_paired_dates,
            compute_portfolio_diagnostics,
            compute_quantile_buckets,
            evaluate_buffered_portfolio,
            evaluate_prediction_coverage,
            evaluate_stratified_ic,
        )
        from research.cross_sectional_backtest import CrossSectionalBacktest
        from strategies.stock.transalpha.backtest import TransAlphaTopKStrategy
        from strategies.stock.transalpha.train import (
            train_lightgbm_baseline,
            train_transalpha,
        )

        eff_test_end = test_end or str(pd.to_datetime(bars["date"]).max().date())
        start_ts = pd.Timestamp(test_start)
        end_ts = pd.Timestamp(eff_test_end)
        work_panel = panel.copy()
        work_panel["date"] = pd.to_datetime(work_panel["date"])
        # Restrict evaluation panel to <= test_end (preserving historical training/lookback window)
        work_panel = work_panel.loc[work_panel["date"] <= end_ts].copy()
        targets = work_panel.loc[
            (work_panel["date"] >= start_ts) & (work_panel["date"] <= end_ts),
            ["date", "ticker", "target"],
        ].copy()
        test_bars = bars.copy()
        test_bars["date"] = pd.to_datetime(test_bars["date"])
        test_bars = test_bars.loc[
            (test_bars["date"] >= start_ts) & (test_bars["date"] <= end_ts)
        ].copy()
        bt_dates = sorted(test_bars["date"].dt.date.unique().tolist())

        fee_model = FeeModel()
        runs_out: list[dict[str, Any]] = []
        nav_by_key: dict[tuple[str, str], pd.Series] = {}

        for model_name in models:
            for family_name, fam_cols in families.items():
                if model_name == "linear":
                    scores = train_linear_baseline(
                        work_panel,
                        fam_cols,
                        train_end=train_end,
                        prediction_start=test_start,
                    )
                elif model_name == "lightgbm":
                    scores = train_lightgbm_baseline(
                        work_panel,
                        fam_cols,
                        train_end=train_end,
                        prediction_start=test_start,
                        params={
                            "n_estimators": 20,
                            "learning_rate": 0.05,
                            "num_leaves": 15,
                            "random_state": random_state,
                            "verbosity": -1,
                        },
                        require_maturity_metadata=True,
                    )
                elif model_name == "transalpha":
                    scores = train_transalpha(
                        work_panel,
                        fam_cols,
                        train_end=train_end,
                        prediction_start=test_start,
                        seq_len=seq_len,
                        d_model=d_model,
                        epochs=epochs,
                        val_start=val_start,
                        val_end=val_end,
                        random_state=random_state,
                        require_maturity_metadata=True,
                    )
                else:
                    raise ValueError(f"Unsupported model_name: {model_name!r}")

                scores["date"] = pd.to_datetime(scores["date"])
                scores = scores.loc[
                    (scores["date"] >= start_ts) & (scores["date"] <= end_ts)
                ].copy()

                broker = SimBroker(
                    {"initial_cash": 1_000_000.0, "bars": test_bars, "risk": {}}
                )
                strat = TransAlphaTopKStrategy(
                    scores, top_k=top_k, rebalance_freq="daily"
                )
                bt = CrossSectionalBacktest(broker)
                bt_results = bt.run(strat, test_bars, bt_dates, defer_fills=True)
                fills_df = extract_actual_fills(bt_results, fee_model=fee_model)
                nav_series = bt.nav_series
                nav_by_key[(model_name, family_name)] = nav_series

                # Equal-weight benchmark over test bars for relative drawdown
                bench_nav = None
                if not test_bars.empty and "close" in test_bars.columns:
                    bw = test_bars[["date", "ticker", "close"]].copy()
                    bw["close"] = pd.to_numeric(bw["close"], errors="coerce")
                    piv = bw.pivot(
                        index="date", columns="ticker", values="close"
                    ).sort_index()
                    eq_ret = piv.pct_change().mean(axis=1).fillna(0.0)
                    bench_nav = (1.0 + eq_ret).cumprod()
                    bench_nav.index = pd.to_datetime(bench_nav.index).date

                exposure_summary: dict[str, Any] = {}
                if not scores.empty and {"industry", "ln_market_cap"}.intersection(
                    work_panel.columns
                ):
                    meta_cols = [
                        c
                        for c in ("date", "ticker", "industry", "ln_market_cap")
                        if c in work_panel.columns
                    ]
                    joined = scores.merge(
                        work_panel[meta_cols], on=["date", "ticker"], how="left"
                    )
                    if "ln_market_cap" in joined.columns:
                        exposure_summary["top_k_mean_ln_mcap"] = float(
                            joined.sort_values("score", ascending=False)
                            .groupby("date")
                            .head(top_k)["ln_market_cap"]
                            .mean()
                        )
                    if "industry" in joined.columns:
                        exposure_summary["top_k_industry_count"] = int(
                            joined.sort_values("score", ascending=False)
                            .groupby("date")
                            .head(top_k)["industry"]
                            .nunique()
                        )

                diagnostics = {
                    "coverage": evaluate_prediction_coverage(scores, targets),
                    "stratified_ic": evaluate_stratified_ic(scores, targets),
                    "quantile_buckets": compute_quantile_buckets(scores, targets),
                    "buffered": evaluate_buffered_portfolio(
                        scores, targets, top_k=top_k, buffer_k=buffer_k
                    ),
                    "portfolio_diagnostics": compute_portfolio_diagnostics(
                        bt_results, net_nav=nav_series, benchmark_nav=bench_nav
                    ),
                    "exposures": exposure_summary,
                }
                eff_cfg = {
                    "model": model_name,
                    "family": family_name,
                    "features": list(fam_cols),
                    "seq_len": seq_len,
                    "d_model": d_model,
                    "epochs": epochs,
                    "top_k": top_k,
                    "buffer_k": buffer_k,
                    "random_state": random_state,
                    "test_start": test_start,
                    "test_end": eff_test_end,
                    "batch_id": batch_id,
                }
                manifest = freeze_manifest(
                    commit=resolve_git_commit(),
                    universe_asof=eff_test_end,
                    features=tuple(fam_cols),
                    data_version=compute_data_snapshot_digest(
                        work_panel, test_bars, fam_cols, include_labels=True
                    ),
                    folds={
                        "train_end": train_end,
                        "val": [val_start, val_end],
                        "test": [test_start, eff_test_end],
                    },
                    label="forward_open_return_1d",
                    costs=fee_model_cost_dict(fee_model),
                    seeds=(random_state,),
                    model_name=model_name,
                    feature_family=family_name,
                    architecture_preset="variant",
                    effective_config=eff_cfg,
                    split_tag=split_tag,
                )
                run_id = new_run_id(manifest, model_name, family_name)
                run_dir = save_experiment_run(
                    store_dir,
                    run_id,
                    manifest,
                    eff_cfg,
                    scores,
                    fills_df,
                    nav_series,
                    diagnostics,
                )
                run_ids.append(run_id)
                if guard is not None and eff_holdout_id is not None:
                    guard.attach_run_ids(
                        eff_holdout_id, batch_id=batch_id, run_ids=run_ids
                    )
                runs_out.append(
                    {
                        "run_id": run_id,
                        "run_dir": str(run_dir),
                        "model": model_name,
                        "family": family_name,
                        "diagnostics": diagnostics,
                    }
                )

        paired_comparisons: list[dict[str, Any]] = []
        baseline_key = next(iter(nav_by_key))
        base_ret = nav_by_key[baseline_key].pct_change().dropna()
        for key, nav_s in nav_by_key.items():
            if key == baseline_key:
                continue
            cand_ret = nav_s.pct_change().dropna()
            paired_comparisons.append(
                {
                    "baseline": baseline_key,
                    "candidate": key,
                    "comparison": compare_paired_dates(
                        cand_ret,
                        base_ret,
                        block_bootstrap=True,
                        block_size=5,
                        n_boot=200,
                    ),
                }
            )
        report = {
            "batch_id": batch_id,
            "run_ids": list(run_ids),
            "runs": runs_out,
            "paired_comparisons": paired_comparisons,
            "test_start": test_start,
            "test_end": eff_test_end,
        }
        report_path = Path(store_dir) / f"comparison_report_{batch_id}.json"
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            json.dumps(report, indent=2, sort_keys=True, default=str),
            encoding="utf-8",
        )
        report["report_path"] = str(report_path)
        if guard is not None and eff_holdout_id is not None:
            guard.mark_status(
                eff_holdout_id,
                "completed",
                batch_id=batch_id,
                run_ids=run_ids,
            )
        return report
    except Exception:
        if guard is not None and eff_holdout_id is not None:
            guard.mark_status(
                eff_holdout_id,
                "interrupted",
                batch_id=batch_id,
                run_ids=run_ids,
            )
        raise
