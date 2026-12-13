"""Training and evaluation helpers for the TransAlpha experiment.

The training boundary is intentionally a long panel: every feature row is known
at that date's close, while the label is the next-open to following-open return.
This allows the standard execution path to make a T+1 open fill without using the
label-period price as a decision input.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
import logging
from dataclasses import asdict
from typing import Iterable, Literal

import numpy as np
import pandas as pd

from factor_library.universe import UniverseConfig, UniverseFilter
from research.ml.signal import write_experiment
from research.ml.transalpha import (
    TransAlphaConfig,
    TransAlphaHybridLoss,
    TransAlphaModel,
)
from research.ml.walk_forward import (
    build_walk_forward_folds,
    compute_time_decay_weights,
)
from research.post_processor import PostProcessor, neutralize
from strategies.stock.transalpha.config import ExperimentConfig

logger = logging.getLogger(__name__)
_KEYS = ["date", "ticker"]


def compute_forward_open_return(bars_daily: pd.DataFrame) -> pd.Series:
    """Return the t+1-open to t+2-open adjusted return, aligned to decision date.

    Sorting occurs on a private copy and results are restored to the caller's
    original index.  Rows without both future opens are ``NaN`` rather than
    back-filled, which makes using the final two dates for fitting impossible.
    """
    missing = [col for col in (*_KEYS, "open") if col not in bars_daily]
    if missing:
        raise ValueError(f"bars_daily is missing columns {missing}")
    work = bars_daily.copy()
    work["_order"] = np.arange(len(work))
    work["date"] = pd.to_datetime(work["date"])
    work = work.sort_values(["ticker", "date"], kind="mergesort")
    price = pd.to_numeric(work["open"], errors="coerce")
    if "adjfactor" in work:
        price = price * pd.to_numeric(work["adjfactor"], errors="coerce")
    entry = price.groupby(work["ticker"], sort=False).shift(-1)
    exit_ = price.groupby(work["ticker"], sort=False).shift(-2)
    result = (exit_ / entry - 1.0).where(entry.gt(0) & exit_.gt(0))
    work["_target"] = result
    ordered = work.sort_values("_order", kind="mergesort").set_index(bars_daily.index)
    return pd.Series(
        ordered["_target"].to_numpy(), index=bars_daily.index, name="target"
    )


def prune_collinear_features(
    df: pd.DataFrame, feature_cols: Iterable[str], threshold: float = 0.85
) -> tuple[list[str], list[tuple[str, str, float]]]:
    """Greedily retain features whose absolute panel Pearson correlation is small."""
    if not 0 < threshold <= 1:
        raise ValueError("threshold must be in (0, 1]")
    cols = list(feature_cols)
    missing = [col for col in cols if col not in df]
    if missing:
        raise ValueError(f"df is missing feature columns {missing}")
    corr = df[cols].apply(pd.to_numeric, errors="coerce").corr(method="pearson")
    kept: list[str] = []
    dropped: list[tuple[str, str, float]] = []
    for col in cols:
        conflicting = next(
            (
                prior
                for prior in kept
                if pd.notna(corr.loc[col, prior])
                and abs(corr.loc[col, prior]) > threshold
            ),
            None,
        )
        if conflicting is None:
            kept.append(col)
        else:
            dropped.append((col, conflicting, float(corr.loc[col, conflicting])))
    return kept, dropped


def preprocess_features(
    features: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    bars_daily: pd.DataFrame | None = None,
    entity_info: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Apply the stock universe and per-date clean → fill → z-score pipeline.

    Neutralisation is applied only when all three metadata fields are available;
    ``is_st`` is honoured as an explicit row-level exclusion when supplied.
    """
    cols = list(feature_cols)
    missing = [col for col in (*_KEYS, *cols) if col not in features]
    if missing:
        raise ValueError(f"features is missing columns {missing}")
    out = features.copy()
    out["date"] = pd.to_datetime(out["date"])
    if "is_st" in out:
        out = out.loc[~out["is_st"].fillna(False).astype(bool)].copy()
    if bars_daily is not None and not bars_daily.empty:
        bars = bars_daily.copy().rename(
            columns={"date": "timestamp", "ticker": "entity_id"}
        )
        if {"timestamp", "entity_id"}.issubset(bars):
            mask = UniverseFilter(UniverseConfig()).filter(bars, entity_info)
            allowed = mask.stack().rename("_allowed").reset_index()
            allowed.columns = ["date", "ticker", "_allowed"]
            allowed["date"] = pd.to_datetime(allowed["date"])
            out = out.merge(allowed, on=_KEYS, how="left")
            out = out.loc[out["_allowed"].fillna(False)].drop(columns="_allowed")
    if len(out) > 50_000:
        import polars as pl

        pl_df = pl.from_pandas(out)
        for col in cols:
            pl_df = pl_df.with_columns(pl.col(col).cast(pl.Float64))
        pl_df = pl_df.with_columns(
            [pl.col(col).median().over("date").alias(f"__med_{col}") for col in cols]
        )
        pl_df = pl_df.with_columns(
            [
                (pl.col(col) - pl.col(f"__med_{col}"))
                .abs()
                .median()
                .over("date")
                .alias(f"__mad_{col}")
                for col in cols
            ]
        )
        pl_df = pl_df.with_columns(
            [
                pl.when(pl.col(f"__mad_{col}") > 0)
                .then(
                    pl.col(col).clip(
                        pl.col(f"__med_{col}") - 3.0 * 1.4826 * pl.col(f"__mad_{col}"),
                        pl.col(f"__med_{col}") + 3.0 * 1.4826 * pl.col(f"__mad_{col}"),
                    )
                )
                .otherwise(pl.col(col))
                .alias(col)
                for col in cols
            ]
        ).drop([f"__med_{col}" for col in cols] + [f"__mad_{col}" for col in cols])
        pl_df = pl_df.with_columns(
            [
                pl.col(col).fill_null(pl.col(col).median().over("date")).alias(col)
                for col in cols
            ]
        )
        pl_df = pl_df.with_columns(
            [
                pl.when(pl.col(col).std().over("date") > 1e-12)
                .then(
                    (pl.col(col) - pl.col(col).mean().over("date"))
                    / pl.col(col).std().over("date")
                )
                .otherwise(0.0)
                .alias(col)
                for col in cols
            ]
        )
        out = pl_df.to_pandas()
        if {"industry", "ln_market_cap"}.issubset(out.columns):
            for col in cols:
                out = neutralize(out, col, size_col="ln_market_cap")
    else:
        processor = PostProcessor()
        for col in cols:
            out[col] = pd.to_numeric(out[col], errors="coerce")
            out = processor.transform(out, col)
            if {"industry", "ln_market_cap"}.issubset(out.columns):
                out = neutralize(out, col, size_col="ln_market_cap")
    return out.sort_values(_KEYS, kind="mergesort").reset_index(drop=True)


def _validate_panel(
    panel: pd.DataFrame, feature_cols: Iterable[str], target_col: str
) -> tuple[pd.DataFrame, list[str]]:
    cols = list(feature_cols)
    required = [*_KEYS, *cols, target_col]
    missing = [col for col in required if col not in panel]
    if missing:
        raise ValueError(f"panel is missing columns {missing}")
    frame = panel[required].copy()
    frame["date"] = pd.to_datetime(frame["date"])
    if frame.duplicated(_KEYS).any():
        raise ValueError("panel has duplicate (date, ticker) rows")
    for col in [*cols, target_col]:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    return frame.dropna(subset=[*cols, target_col]), cols


def _split_panel(
    panel: pd.DataFrame,
    train_end: str | pd.Timestamp | None,
    prediction_start: str | pd.Timestamp | None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    if train_end is None:
        # Useful for small synthetic smoke tests: reserve the final third OOS.
        dates = np.sort(panel["date"].unique())
        boundary = dates[max(0, int(len(dates) * 2 / 3) - 1)]
    else:
        boundary = pd.Timestamp(train_end)
    train = panel.loc[panel["date"] <= boundary]
    pred = panel.loc[panel["date"] > boundary]
    if prediction_start is not None:
        pred = pred.loc[pred["date"] >= pd.Timestamp(prediction_start)]
    if train.empty or pred.empty:
        raise ValueError("train and OOS prediction periods must both contain rows")
    return train, pred


def _prediction_frame(frame: pd.DataFrame, values: np.ndarray) -> pd.DataFrame:
    return (
        frame[_KEYS]
        .assign(score=np.asarray(values, dtype="float64"))
        .reset_index(drop=True)
    )


def train_lightgbm_baseline(
    panel: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    target_col: str = "target",
    train_end: str | pd.Timestamp | None = None,
    prediction_start: str | pd.Timestamp | None = None,
    params: dict[str, object] | None = None,
) -> pd.DataFrame:
    """Fit a LightGBM regressor strictly before the OOS period and score OOS rows."""
    import lightgbm as lgb

    clean, cols = _validate_panel(panel, feature_cols, target_col)
    train, pred = _split_panel(clean, train_end, prediction_start)
    model_params = {"n_estimators": 200, "seed": 7, "verbosity": -1}
    model_params.update(params or {})
    rounds = int(model_params.pop("n_estimators", 200))
    # Native LightGBM API avoids an unnecessary scikit-learn runtime dependency.
    dataset = lgb.Dataset(train[cols], label=train[target_col], free_raw_data=False)
    model = lgb.train(model_params, dataset, num_boost_round=rounds)
    return _prediction_frame(pred, model.predict(pred[cols]))


def _normalize_training_targets(
    frame: pd.DataFrame, target_col: str, boundary: pd.Timestamp
) -> pd.DataFrame:
    """Two-sided 2.5% winsorization + per-date z-score on fitting rows only."""
    out = frame.copy()
    mask = out["date"] <= boundary
    if not mask.any():
        return out

    def _winsorize_and_zscore(series: pd.Series) -> pd.Series:
        vals = series.astype("float64")
        if vals.notna().sum() < 2:
            return vals.where(vals.isna(), 0.0)
        low, high = float(vals.quantile(0.025)), float(vals.quantile(0.975))
        clipped = vals.clip(low, high)
        mu, sigma = float(clipped.mean()), float(clipped.std())
        if not np.isfinite(sigma) or sigma <= 1e-12:
            return clipped.where(clipped.isna(), 0.0)
        return (clipped - mu) / sigma

    out.loc[mask, target_col] = (
        out.loc[mask]
        .groupby("date", sort=False)[target_col]
        .transform(_winsorize_and_zscore)
    )
    return out


def train_transalpha(
    panel: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    target_col: str = "target",
    train_end: str | pd.Timestamp | None = None,
    prediction_start: str | pd.Timestamp | None = None,
    prediction_end: str | pd.Timestamp | None = None,
    val_start: str | pd.Timestamp | None = None,
    val_end: str | pd.Timestamp | None = None,
    seq_len: int = 20,
    d_model: int = 64,
    dropout: float = 0.1,
    tau: float = 1.0,
    head_type: Literal["mlp", "rankglu"] = "mlp",
    bottleneck_dim: int = 64,
    normalize_target: bool = False,
    activation: Literal["relu", "gelu", "silu"] = "relu",
    pool_mode: Literal["last_max", "last_max_min"] = "last_max",
    use_temporal_decay: bool = False,
    decay_init: float = -3.5,
    use_soft_threshold: bool = False,
    ranking_method: Literal["pairwise", "isotonic"] = "pairwise",
    lr: float = 1e-3,
    epochs: int = 20,
    weight_decay: float = 1e-5,
    decay_half_life: int = 252,
    early_stopping_patience: int = 5,
    random_state: int = 7,
) -> pd.DataFrame:
    """Train TransAlpha with causal sequences and validation-RankIC early stopping."""
    if seq_len < 1 or epochs < 1 or tau <= 0:
        raise ValueError("seq_len, epochs and tau must be positive")
    if d_model < 1 or not 0 <= dropout < 1 or lr <= 0 or weight_decay < 0:
        raise ValueError("invalid TransAlpha hyperparameters")
    if decay_half_life < 1 or early_stopping_patience < 1:
        raise ValueError("decay_half_life and early_stopping_patience must be positive")
    clean, cols = _validate_panel(panel, feature_cols, target_col)
    train, _ = _split_panel(clean, train_end, prediction_start)
    boundary = train["date"].max()
    if (val_start is None) != (val_end is None):
        raise ValueError("val_start and val_end must be provided together")
    val_mask = pd.Series(False, index=clean.index)
    fit_boundary = boundary
    if val_start is not None and val_end is not None:
        v_start, v_end = pd.Timestamp(val_start), pd.Timestamp(val_end)
        if v_end < v_start:
            raise ValueError("val_end must be on or after val_start")
        val_mask = clean["date"].between(v_start, v_end)
        fit_boundary = max(boundary, v_end)
    train_dates = set(train.loc[~val_mask.loc[train.index], "date"])
    val_dates = set(clean.loc[val_mask, "date"])
    if not train_dates:
        raise ValueError("training period contains no rows after validation split")

    if normalize_target:
        clean = _normalize_training_targets(clean, target_col, fit_boundary)

    import torch

    from research.ml.transalpha import CrossSectionalSequenceDataset

    dataset = CrossSectionalSequenceDataset(
        clean, cols, target_col=target_col, seq_len=seq_len
    )
    train_indices = [i for i, d in enumerate(dataset.dates) if d in train_dates]
    val_indices = [i for i, d in enumerate(dataset.dates) if d in val_dates]
    pred_indices = [i for i, d in enumerate(dataset.dates) if d > fit_boundary]
    if prediction_start is not None:
        ps = pd.Timestamp(prediction_start)
        pred_indices = [i for i in pred_indices if dataset.dates[i] >= ps]
    if prediction_end is not None:
        pe = pd.Timestamp(prediction_end)
        pred_indices = [i for i in pred_indices if dataset.dates[i] <= pe]

    if not train_indices or not pred_indices:
        raise ValueError(
            "insufficient per-ticker history for TransAlpha training/OOS scoring"
        )

    torch.manual_seed(random_state)
    rng = np.random.default_rng(random_state)
    if torch.cuda.is_available():
        device = torch.device("cuda")
    elif torch.backends.mps.is_available():
        device = torch.device("mps")
    else:
        device = torch.device("cpu")

    model_config = TransAlphaConfig(
        num_features=len(cols),
        seq_len=seq_len,
        d_model=d_model,
        dropout=dropout,
        tau=tau,
        lambda_reg=weight_decay,
        head_type=head_type,
        bottleneck_dim=bottleneck_dim,
        activation=activation,
        pool_mode=pool_mode,
        use_temporal_decay=use_temporal_decay,
        decay_init=decay_init,
        use_soft_threshold=use_soft_threshold,
        ranking_method=ranking_method,
    )
    model = TransAlphaModel(model_config).to(device)
    optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)
    loss_fn = TransAlphaHybridLoss(model_config).to(device)
    ordered_train_dates = sorted(dataset.dates[i] for i in train_indices)
    date_weights = dict(
        zip(
            ordered_train_dates,
            compute_time_decay_weights(
                ordered_train_dates, boundary, half_life=decay_half_life
            ),
            strict=True,
        )
    )

    def rank_ic(indices: list[int]) -> float:
        values: list[float] = []
        model.eval()
        with torch.no_grad():
            for idx in indices:
                x_b, y_b = dataset[idx]
                score = model(x_b.to(device)).reshape(-1).cpu().numpy()
                target_arr = y_b.numpy().astype("float64")
                value = pd.Series(score).corr(pd.Series(target_arr), method="spearman")
                if pd.notna(value):
                    values.append(float(value))
        return float(np.mean(values)) if values else float("nan")

    best_state: dict[str, object] | None = None
    best_rank_ic = -np.inf
    stale_epochs = 0
    for _ in range(epochs):
        model.train()
        for idx in rng.permutation(train_indices):
            i = int(idx)
            day = dataset.dates[i]
            x_b, y_b = dataset[i]
            optimizer.zero_grad(set_to_none=True)
            loss = loss_fn(model(x_b.to(device)).reshape(-1), y_b.to(device), model)
            (loss * float(date_weights[day])).backward()
            optimizer.step()
        if val_indices:
            validation_rank_ic = rank_ic(val_indices)
            if np.isfinite(validation_rank_ic) and validation_rank_ic > best_rank_ic:
                best_rank_ic = validation_rank_ic
                best_state = deepcopy(model.state_dict())
                stale_epochs = 0
            else:
                stale_epochs += 1
                if stale_epochs >= early_stopping_patience:
                    break
    if best_state is not None:
        model.load_state_dict(best_state)

    result_rows: list[tuple[pd.Timestamp, str, float]] = []
    model.eval()
    with torch.no_grad():
        for idx in pred_indices:
            day, tickers, x_b, _ = dataset.get_batch(idx)
            scores = model(x_b.to(device)).reshape(-1).cpu().numpy()
            result_rows.extend(
                (day, str(ticker), float(score))
                for ticker, score in zip(tickers, scores, strict=True)
            )
    result = pd.DataFrame(result_rows, columns=[*_KEYS, "score"])
    return result.sort_values(_KEYS, kind="mergesort").reset_index(drop=True)


def run_walk_forward_transalpha(
    panel: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    target_col: str = "target",
    train_years: int = 4,
    step_months: int = 6,
    val_days: int = 60,
    purge_days: int = 2,
    decay_half_life: int = 252,
    seq_len: int = 20,
    d_model: int = 64,
    dropout: float = 0.1,
    tau: float = 1.0,
    activation: Literal["relu", "gelu", "silu"] = "relu",
    pool_mode: Literal["last_max", "last_max_min"] = "last_max",
    use_temporal_decay: bool = False,
    decay_init: float = -3.5,
    head_type: Literal["mlp", "rankglu"] = "mlp",
    bottleneck_dim: int = 64,
    normalize_target: bool = False,
    lr: float = 1e-3,
    epochs: int = 20,
    weight_decay: float = 1e-5,
    early_stopping_patience: int = 5,
    random_state: int = 7,
) -> pd.DataFrame:
    """Fit one leakage-safe TransAlpha model per fold and concatenate OOS scores."""
    clean, _ = _validate_panel(panel, feature_cols, target_col)
    folds = build_walk_forward_folds(
        clean["date"].unique(),
        train_years=train_years,
        step_months=step_months,
        val_days=val_days,
        purge_days=purge_days,
    )
    predictions: list[pd.DataFrame] = []
    for fold in folds:
        fold_predictions = train_transalpha(
            clean,
            feature_cols,
            target_col=target_col,
            train_end=fold.train_end,
            prediction_start=fold.test_start,
            prediction_end=fold.test_end,
            val_start=fold.val_start,
            val_end=fold.val_end,
            seq_len=seq_len,
            d_model=d_model,
            dropout=dropout,
            tau=tau,
            head_type=head_type,
            bottleneck_dim=bottleneck_dim,
            normalize_target=normalize_target,
            activation=activation,
            pool_mode=pool_mode,
            use_temporal_decay=use_temporal_decay,
            decay_init=decay_init,
            lr=lr,
            epochs=epochs,
            weight_decay=weight_decay,
            decay_half_life=decay_half_life,
            early_stopping_patience=early_stopping_patience,
            random_state=random_state + fold.fold_id,
        )
        predictions.append(
            fold_predictions.loc[
                fold_predictions["date"].between(fold.test_start, fold.test_end)
            ]
        )
    if not predictions:
        return pd.DataFrame(columns=[*_KEYS, "score"])
    return (
        pd.concat(predictions, ignore_index=True)
        .sort_values(_KEYS, kind="mergesort")
        .reset_index(drop=True)
    )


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
        required = {"date", "ticker"}
        if not required.issubset(index_weights):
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
    """Report IC after daily industry-and-size neutralisation of model scores.

    Neutralisation is deliberately performed before every universe split, so the
    CSI reports are evaluations of one common All-A pure-alpha signal rather
    than separately fitted, index-specific residuals.  When either metadata
    frame is absent scores are left unchanged, which keeps the helper useful on
    historical panels that do not carry both exposures.
    """
    required = set(_KEYS + ["score"])
    if not required.issubset(preds.columns):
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


def _load_experiment_panel(
    config: ExperimentConfig,
) -> tuple[pd.DataFrame, list[str], pd.DataFrame]:
    """Load daily bars and precomputed factor parquets via Polars streaming."""
    import polars as pl

    from core.config import get_data_root

    root = get_data_root()
    daily_files = sorted(
        p
        for p in (root / "asset" / "cn_stock_bars_daily").glob("*.parquet")
        if not p.name.startswith("._")
        and len(p.stem) == 10
        and config.train_start <= p.stem <= config.test_end
    )
    bars = (
        pl.scan_parquet(daily_files)
        .select(
            [
                pl.col("trade_date").alias("date"),
                pl.col("ticker"),
                pl.col("open"),
                pl.col("high"),
                pl.col("low"),
                pl.col("close"),
                pl.col("volume"),
                pl.col("amount"),
                pl.col("adjfactor"),
            ]
        )
        .sort(["date", "ticker"])
        .collect(engine="streaming")
        .to_pandas()
    )
    bars["date"] = pd.to_datetime(bars["date"])
    labels = compute_forward_open_return(bars)
    panel = bars[_KEYS].copy()
    panel["target"] = labels

    start_year = int(config.train_start[:4])
    end_year = int(config.test_end[:4])
    for name in config.feature_names:
        factor_dir = root / "factors" / "daily" / name / "v1.0"
        factor_files = sorted(
            p
            for p in factor_dir.glob("*.parquet")
            if not p.name.startswith("._")
            and p.stem.isdigit()
            and start_year <= int(p.stem) <= end_year
        )
        factor = (
            pl.scan_parquet(factor_files)
            .filter(
                (pl.col("date").cast(pl.Utf8) >= config.train_start)
                & (pl.col("date").cast(pl.Utf8) <= config.test_end)
            )
            .select(["date", "ticker", name])
            .collect(engine="streaming")
            .to_pandas()
        )
        factor["date"] = pd.to_datetime(factor["date"])
        panel = panel.merge(factor, on=_KEYS, how="left")
    return panel, list(config.feature_names), bars


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run TransAlpha LightGBM/Transformer comparison"
    )
    parser.add_argument("--mode", choices=("full_16f", "l2_18f"), default="full_16f")
    parser.add_argument("--experiment-id", default="transalpha")
    args = parser.parse_args(argv)
    config = ExperimentConfig(mode=args.mode)
    panel, features, bars = _load_experiment_panel(config)
    panel = preprocess_features(panel, features, bars_daily=bars)
    features, dropped = prune_collinear_features(
        panel, features, config.collinearity_threshold
    )
    lgbm = train_lightgbm_baseline(
        panel,
        features,
        train_end=config.train_end,
        prediction_start=config.test_start,
        params=config.lightgbm_params,
    )
    transalpha = train_transalpha(
        panel,
        features,
        train_end=config.train_end,
        prediction_start=config.test_start,
        seq_len=config.seq_len,
        d_model=config.d_model,
        dropout=config.dropout,
        tau=config.tau,
        activation=config.activation,
        pool_mode=config.pool_mode,
        use_temporal_decay=config.use_temporal_decay,
        decay_init=config.decay_init,
        lr=config.lr,
        epochs=config.epochs,
        weight_decay=config.weight_decay,
        val_start=config.val_start,
        val_end=config.val_end,
        decay_half_life=config.decay_half_life,
        early_stopping_patience=config.early_stopping_patience,
    )
    targets = panel.loc[
        panel["date"] >= pd.Timestamp(config.test_start), _KEYS + ["target"]
    ]
    metrics = {
        "lightgbm": evaluate_stratified_ic(lgbm, targets),
        "transalpha": evaluate_stratified_ic(transalpha, targets),
        "dropped_features": dropped,
    }
    path = write_experiment(args.experiment_id, metrics, asdict(config))
    logger.info("TransAlpha experiment saved to %s", path)


if __name__ == "__main__":
    main()
