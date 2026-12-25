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
from pathlib import Path
from typing import Iterable, Literal

import numpy as np
import pandas as pd

from research.backtest_metrics import (
    deflated_sharpe_ratio,
    evaluate_buffered_portfolio,
    evaluate_pure_alpha_ic as evaluate_pure_alpha_ic,
    evaluate_stratified_ic,
)
from research.labeling import (
    build_forward_open_labels,
    forward_open_return,
    transform_target,
)
from research.ml.experiment import (
    HoldoutGuard,
    compute_data_snapshot_digest,
    extract_actual_fills,
    fee_model_cost_dict,
    freeze_manifest,
    new_run_id,
    resolve_git_commit,
    save_experiment_run,
)
from research.ml.transalpha import (
    TransAlphaConfig,
    TransAlphaHybridLoss,
    TransAlphaModel,
)
from research.ml.walk_forward import (
    build_walk_forward_folds,
    compute_time_decay_weights,
)
from research.panel import preprocess_cross_sectional_features
from strategies.stock.transalpha.config import ExperimentConfig

logger = logging.getLogger(__name__)
_KEYS = ["date", "ticker"]


def compute_forward_open_return(
    bars_daily: pd.DataFrame, *, horizon: int = 1
) -> pd.Series:
    """Return the adjusted ``t+1 open -> t+1+horizon open`` return aligned to date ``t``."""
    return forward_open_return(bars_daily, horizon=horizon)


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
    """Delegate cross-sectional preprocessing to :func:`research.panel.preprocess_cross_sectional_features`."""
    return preprocess_cross_sectional_features(
        features, feature_cols, bars_daily=bars_daily, entity_info=entity_info
    )


def _validate_feature_panel(
    panel: pd.DataFrame, feature_cols: Iterable[str]
) -> tuple[pd.DataFrame, list[str]]:
    cols = list(feature_cols)
    required = [*_KEYS, *cols]
    missing = [col for col in required if col not in panel]
    if missing:
        raise ValueError(f"panel is missing columns {missing}")
    extra = [
        col
        for col in (
            "decision_time",
            "entry_time",
            "label_end_time",
            "label_available_at",
            "label_status",
            "target",
        )
        if col in panel.columns and col not in required
    ]
    frame = panel[[*required, *extra]].copy()
    frame["date"] = pd.to_datetime(frame["date"])
    if frame.duplicated(_KEYS).any():
        raise ValueError("panel has duplicate (date, ticker) rows")
    for col in cols:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    return frame.dropna(subset=cols), cols


def _filter_mature_labeled_rows(
    frame: pd.DataFrame,
    target_col: str,
    *,
    fit_cutoff: pd.Timestamp | None = None,
    label_end_before: pd.Timestamp | None = None,
    require_maturity_metadata: bool = False,
) -> pd.DataFrame:
    if target_col not in frame.columns:
        raise ValueError(f"panel is missing target column {target_col!r}")
    if require_maturity_metadata:
        missing_meta = [
            col
            for col in ("label_available_at", "label_end_time")
            if col not in frame.columns
        ]
        if missing_meta:
            raise ValueError(
                f"formal training mode requires {missing_meta} maturity metadata"
            )
    out = frame.copy()
    out[target_col] = pd.to_numeric(out[target_col], errors="coerce")
    out = out.dropna(subset=[target_col])
    if "label_available_at" in out.columns and fit_cutoff is not None:
        avail = pd.to_datetime(out["label_available_at"])
        out = out.loc[avail <= fit_cutoff]
    if "label_end_time" in out.columns and label_end_before is not None:
        end_ts = pd.to_datetime(out["label_end_time"])
        out = out.loc[end_ts < label_end_before]
    return out


def _validate_panel(
    panel: pd.DataFrame, feature_cols: Iterable[str], target_col: str
) -> tuple[pd.DataFrame, list[str]]:
    frame, cols = _validate_feature_panel(panel, feature_cols)
    if target_col not in panel.columns:
        raise ValueError(f"panel is missing columns {[target_col]}")
    frame[target_col] = pd.to_numeric(
        panel.loc[frame.index, target_col], errors="coerce"
    )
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


def predict_lightgbm(
    model: object,
    panel: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    prediction_start: str | pd.Timestamp | None = None,
    prediction_end: str | pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Score a feature panel using a fitted LightGBM model without touching targets."""
    clean, cols = _validate_feature_panel(panel, feature_cols)
    pred = clean
    if prediction_start is not None:
        pred = pred.loc[pred["date"] >= pd.Timestamp(prediction_start)]
    if prediction_end is not None:
        pred = pred.loc[pred["date"] <= pd.Timestamp(prediction_end)]
    if pred.empty:
        return pd.DataFrame(columns=[*_KEYS, "score"])
    return _prediction_frame(pred, model.predict(pred[cols]))


def train_lightgbm_baseline(
    panel: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    target_col: str = "target",
    train_end: str | pd.Timestamp | None = None,
    prediction_start: str | pd.Timestamp | None = None,
    params: dict[str, object] | None = None,
    normalize_target: bool = False,
    require_maturity_metadata: bool = False,
) -> pd.DataFrame:
    """Fit a LightGBM regressor strictly before the OOS period and score OOS rows."""
    import lightgbm as lgb

    clean_features, cols = _validate_feature_panel(panel, feature_cols)
    train_raw, pred = _split_panel(clean_features, train_end, prediction_start)
    boundary = train_raw["date"].max()
    train = _filter_mature_labeled_rows(
        train_raw,
        target_col,
        fit_cutoff=boundary,
        require_maturity_metadata=require_maturity_metadata,
    )
    if train.empty:
        raise ValueError("training period contains no mature labeled rows")
    if normalize_target:
        train = transform_target(train, target_col, boundary)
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
    return transform_target(frame, target_col, boundary)


def score_transalpha(
    model: TransAlphaModel,
    panel: pd.DataFrame,
    feature_cols: Iterable[str],
    *,
    seq_len: int = 20,
    prediction_start: str | pd.Timestamp | None = None,
    prediction_end: str | pd.Timestamp | None = None,
    device: object | None = None,
) -> pd.DataFrame:
    """Score a feature panel using a fitted TransAlphaModel without touching targets."""
    import torch

    from research.ml.transalpha import CrossSectionalSequenceDataset

    clean_features, cols = _validate_feature_panel(panel, feature_cols)
    pred_dataset = CrossSectionalSequenceDataset(
        clean_features, cols, target_col=None, seq_len=seq_len, require_target=False
    )
    indices = list(range(len(pred_dataset)))
    if prediction_start is not None:
        ps = pd.Timestamp(prediction_start)
        indices = [i for i in indices if pred_dataset.dates[i] >= ps]
    if prediction_end is not None:
        pe = pd.Timestamp(prediction_end)
        indices = [i for i in indices if pred_dataset.dates[i] <= pe]
    if not indices:
        return pd.DataFrame(columns=[*_KEYS, "score"])
    target_device = device if device is not None else next(model.parameters()).device
    result_rows: list[tuple[pd.Timestamp, str, float]] = []
    model.eval()
    with torch.no_grad():
        for idx in indices:
            day, tickers, x_b, _ = pred_dataset.get_batch(idx)
            scores = model(x_b.to(target_device)).reshape(-1).cpu().numpy()
            result_rows.extend(
                (day, str(ticker), float(score))
                for ticker, score in zip(tickers, scores, strict=True)
            )
    result = pd.DataFrame(result_rows, columns=[*_KEYS, "score"])
    return result.sort_values(_KEYS, kind="mergesort").reset_index(drop=True)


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
    require_maturity_metadata: bool = False,
) -> pd.DataFrame:
    """Train TransAlpha with causal sequences and validation-RankIC early stopping."""
    if seq_len < 1 or epochs < 1 or tau <= 0:
        raise ValueError("seq_len, epochs and tau must be positive")
    if d_model < 1 or not 0 <= dropout < 1 or lr <= 0 or weight_decay < 0:
        raise ValueError("invalid TransAlpha hyperparameters")
    if decay_half_life < 1 or early_stopping_patience < 1:
        raise ValueError("decay_half_life and early_stopping_patience must be positive")
    clean_features, cols = _validate_feature_panel(panel, feature_cols)
    train_raw, _ = _split_panel(clean_features, train_end, prediction_start)
    boundary = train_raw["date"].max()
    if (val_start is None) != (val_end is None):
        raise ValueError("val_start and val_end must be provided together")
    val_mask = pd.Series(False, index=clean_features.index)
    fit_boundary = boundary
    if val_start is not None and val_end is not None:
        v_start, v_end = pd.Timestamp(val_start), pd.Timestamp(val_end)
        if v_end < v_start:
            raise ValueError("val_end must be on or after val_start")
        val_mask = clean_features["date"].between(v_start, v_end)
        fit_boundary = max(boundary, v_end)
    train_dates = set(train_raw.loc[~val_mask.loc[train_raw.index], "date"])
    val_dates = set(clean_features.loc[val_mask, "date"])
    if not train_dates:
        raise ValueError("training period contains no rows after validation split")

    train_fit_cutoff = (
        pd.Timestamp(val_start) if val_start is not None else fit_boundary
    )
    train_end_before = (
        pd.Timestamp(val_start)
        if val_start is not None
        else (pd.Timestamp(prediction_start) if prediction_start is not None else None)
    )
    train_fit = _filter_mature_labeled_rows(
        clean_features.loc[clean_features["date"].isin(train_dates)],
        target_col,
        fit_cutoff=train_fit_cutoff,
        label_end_before=train_end_before,
        require_maturity_metadata=require_maturity_metadata,
    )
    if val_dates:
        val_fit_cutoff = (
            pd.Timestamp(prediction_start)
            if prediction_start is not None
            else fit_boundary
        )
        val_end_before = (
            pd.Timestamp(prediction_start) if prediction_start is not None else None
        )
        val_fit = _filter_mature_labeled_rows(
            clean_features.loc[clean_features["date"].isin(val_dates)],
            target_col,
            fit_cutoff=val_fit_cutoff,
            label_end_before=val_end_before,
            require_maturity_metadata=require_maturity_metadata,
        )
        fit_frame = pd.concat([train_fit, val_fit], ignore_index=False).sort_values(
            _KEYS, kind="mergesort"
        )
    else:
        fit_frame = train_fit
    if normalize_target:
        fit_frame = _normalize_training_targets(fit_frame, target_col, fit_boundary)

    import torch

    from research.ml.transalpha import CrossSectionalSequenceDataset

    dataset = CrossSectionalSequenceDataset(
        fit_frame, cols, target_col=target_col, seq_len=seq_len, require_target=True
    )
    pred_dataset = CrossSectionalSequenceDataset(
        clean_features, cols, target_col=None, seq_len=seq_len, require_target=False
    )
    train_indices = [i for i, d in enumerate(dataset.dates) if d in train_dates]
    val_indices = [i for i, d in enumerate(dataset.dates) if d in val_dates]
    pred_indices = [i for i, d in enumerate(pred_dataset.dates) if d > fit_boundary]
    if prediction_start is not None:
        ps = pd.Timestamp(prediction_start)
        pred_indices = [i for i in pred_indices if pred_dataset.dates[i] >= ps]
    if prediction_end is not None:
        pe = pd.Timestamp(prediction_end)
        pred_indices = [i for i in pred_indices if pred_dataset.dates[i] <= pe]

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
            day, tickers, x_b, _ = pred_dataset.get_batch(idx)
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
    oos_start: str | pd.Timestamp | None = None,
    fold_cache_dir: str | Path | None = None,
    window_mode: Literal["expanding", "rolling"] = "expanding",
    collinearity_threshold: float | None = None,
    require_maturity_metadata: bool = False,
) -> pd.DataFrame:
    """Fit one leakage-safe TransAlpha model per fold and concatenate OOS scores."""
    import hashlib
    import json
    import time

    clean, cols = _validate_feature_panel(panel, feature_cols)
    folds = build_walk_forward_folds(
        clean["date"].unique(),
        train_years=train_years,
        step_months=step_months,
        val_days=val_days,
        purge_days=purge_days,
        window_mode=window_mode,
    )
    if oos_start is not None:
        cutoff = pd.Timestamp(oos_start)
        folds = [f for f in folds if pd.Timestamp(f.test_end) >= cutoff]
    cache_path = Path(fold_cache_dir) if fold_cache_dir is not None else None
    if cache_path is not None:
        cache_path.mkdir(parents=True, exist_ok=True)
    predictions: list[pd.DataFrame] = []
    for pos, fold in enumerate(folds, 1):
        fold_panel = clean.loc[
            clean["date"].between(fold.train_start, fold.test_end)
        ].copy()
        if collinearity_threshold is not None:
            train_slice = fold_panel.loc[fold_panel["date"] <= fold.train_end]
            selected_cols, _ = prune_collinear_features(
                train_slice, cols, threshold=collinearity_threshold
            )
        else:
            selected_cols = list(cols)

        def _frame_digest(df: pd.DataFrame, subset_cols: list[str]) -> str:
            present = [c for c in subset_cols if c in df.columns]
            if df.empty or not present:
                return "empty"
            ordered = df[present].sort_values(
                [c for c in _KEYS if c in present], kind="mergesort"
            )
            hashed = pd.util.hash_pandas_object(ordered, index=False).to_numpy()
            return hashlib.sha256(hashed.tobytes()).hexdigest()

        fit_rows = fold_panel.loc[fold_panel["date"] <= fold.val_end]
        fit_fp = _frame_digest(
            fit_rows,
            [
                *_KEYS,
                *selected_cols,
                target_col,
                "label_available_at",
                "label_end_time",
            ],
        )
        # Hash all features across the entire fold_panel (including purge-gap history
        # entering the seq_len window), while strictly excluding target/future labels.
        pred_fp = _frame_digest(fold_panel, [*_KEYS, *selected_cols])

        fold_meta_payload = {
            "model_version": "transalpha_wf_v2",
            "fold_id": fold.fold_id,
            "window_mode": window_mode,
            "train_start": str(fold.train_start.date()),
            "train_end": str(fold.train_end.date()),
            "val_start": str(fold.val_start.date()),
            "val_end": str(fold.val_end.date()),
            "test_start": str(fold.test_start.date()),
            "test_end": str(fold.test_end.date()),
            "feature_cols": cols,
            "selected_cols": selected_cols,
            "collinearity_threshold": collinearity_threshold,
            "target_col": target_col,
            "seq_len": seq_len,
            "d_model": d_model,
            "dropout": dropout,
            "tau": tau,
            "head_type": head_type,
            "bottleneck_dim": bottleneck_dim,
            "normalize_target": normalize_target,
            "activation": activation,
            "pool_mode": pool_mode,
            "use_temporal_decay": use_temporal_decay,
            "decay_init": decay_init,
            "lr": lr,
            "epochs": epochs,
            "weight_decay": weight_decay,
            "decay_half_life": decay_half_life,
            "early_stopping_patience": early_stopping_patience,
            "random_state": random_state + fold.fold_id,
            "require_maturity_metadata": require_maturity_metadata,
            "train_fit_fingerprint": fit_fp,
            "pred_feature_fingerprint": pred_fp,
            "n_rows": len(fold_panel),
        }
        cache_key = hashlib.sha256(
            json.dumps(fold_meta_payload, sort_keys=True).encode("utf-8")
        ).hexdigest()

        fold_file = (
            cache_path / f"fold_{fold.fold_id:02d}.parquet" if cache_path else None
        )
        meta_file = (
            cache_path / f"fold_{fold.fold_id:02d}.meta.json" if cache_path else None
        )
        if (
            fold_file is not None
            and meta_file is not None
            and fold_file.exists()
            and meta_file.exists()
        ):
            cached_meta = json.loads(meta_file.read_text(encoding="utf-8"))
            if cached_meta.get("cache_key") == cache_key:
                logger.info(
                    "WF fold %d/%d (id=%d): loaded from %s",
                    pos,
                    len(folds),
                    fold.fold_id,
                    fold_file.name,
                )
                predictions.append(pd.read_parquet(fold_file))
                continue
        t0 = time.monotonic()
        logger.info(
            "WF fold %d/%d (id=%d): train=%s..%s val=%s..%s test=%s..%s features=%d",
            pos,
            len(folds),
            fold.fold_id,
            fold.train_start.date(),
            fold.train_end.date(),
            fold.val_start.date(),
            fold.val_end.date(),
            fold.test_start.date(),
            fold.test_end.date(),
            len(selected_cols),
        )
        fold_predictions = train_transalpha(
            fold_panel,
            selected_cols,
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
            require_maturity_metadata=require_maturity_metadata,
        )
        trimmed = fold_predictions.loc[
            fold_predictions["date"].between(fold.test_start, fold.test_end)
        ].copy()
        if fold_file is not None and meta_file is not None:
            trimmed.to_parquet(fold_file, index=False)
            fold_meta_payload["cache_key"] = cache_key
            meta_file.write_text(
                json.dumps(fold_meta_payload, indent=2, sort_keys=True),
                encoding="utf-8",
            )
        logger.info(
            "WF fold %d/%d (id=%d): finished in %.1fs (%d rows)",
            pos,
            len(folds),
            fold.fold_id,
            time.monotonic() - t0,
            len(trimmed),
        )
        predictions.append(trimmed)
    if not predictions:
        return pd.DataFrame(columns=[*_KEYS, "score"])
    return (
        pd.concat(predictions, ignore_index=True)
        .sort_values(_KEYS, kind="mergesort")
        .reset_index(drop=True)
    )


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
    cal_path = root / "asset" / "cn_calendar" / "sse.parquet"
    if not cal_path.exists():
        raise FileNotFoundError(f"Official trading calendar not found: {cal_path}")
    cal_df = pd.read_parquet(cal_path)
    date_col = "cal_date" if "cal_date" in cal_df.columns else "trade_date"
    if "is_open" in cal_df.columns:
        cal_df = cal_df.loc[cal_df["is_open"].astype(bool)]
    calendar = pd.DatetimeIndex(sorted(pd.to_datetime(cal_df[date_col]).unique()))
    labels_df = build_forward_open_labels(bars, horizon=1, calendar=calendar)
    panel = labels_df[
        [
            *_KEYS,
            "decision_time",
            "entry_time",
            "label_end_time",
            "label_available_at",
            "label_status",
            "target",
        ]
    ].copy()

    from factor_library.stock.orderflow import TradeImbalance
    from factor_library.stock.orderflow_microstructure import (
        MICROSTRUCTURE_FACTOR_NAMES,
        MICROSTRUCTURE_FACTOR_VERSION,
    )

    def _resolve_factor_version(factor_name: str) -> str:
        if factor_name in MICROSTRUCTURE_FACTOR_NAMES:
            return MICROSTRUCTURE_FACTOR_VERSION
        if factor_name == TradeImbalance.name:
            return TradeImbalance.version
        return "1.0"

    start_year = int(config.train_start[:4])
    end_year = int(config.test_end[:4])
    for name in config.feature_names:
        version = _resolve_factor_version(name)
        factor_dir = root / "factors" / "daily" / name / f"v{version}"
        if not factor_dir.exists():
            raise FileNotFoundError(
                f"Factor {name!r} version v{version} directory not found: {factor_dir}"
            )
        factor_files = sorted(
            p
            for p in factor_dir.glob("*.parquet")
            if not p.name.startswith("._")
            and p.stem.isdigit()
            and start_year <= int(p.stem) <= end_year
        )
        if not factor_files:
            raise FileNotFoundError(
                f"No parquet partitions for factor {name!r} v{version} in {factor_dir}"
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
    parser.add_argument(
        "--mode",
        choices=("full_16f", "l2_18f", "l2_32f", "full_32f"),
        default="full_16f",
    )
    parser.add_argument("--experiment-id", default="transalpha")
    parser.add_argument("--store-dir", default="experiments")
    parser.add_argument(
        "--split-tag",
        choices=("dev", "holdout"),
        default="dev",
    )
    parser.add_argument("--holdout-id", default=None)
    parser.add_argument(
        "--normalize-target",
        action=argparse.BooleanOptionalAction,
        default=True,
    )
    parser.add_argument("--num-trials", type=int, default=1)
    args = parser.parse_args(argv)
    config = ExperimentConfig(
        mode=args.mode,
        normalize_target=args.normalize_target,
        num_trials=args.num_trials,
    )
    guard: HoldoutGuard | None = None
    eff_holdout_id: str | None = None
    if args.split_tag == "holdout":
        eff_holdout_id = (
            args.holdout_id or f"holdout_{config.test_start}_{config.test_end}"
        )
        guard = HoldoutGuard(args.store_dir)
        guard.claim_evaluation(
            eff_holdout_id,
            start=config.test_start,
            end=config.test_end,
            run_id=f"pending_{args.experiment_id}_{eff_holdout_id}",
        )
    try:
        panel, features, bars = _load_experiment_panel(config)
        if guard is not None and eff_holdout_id is not None:
            guard.mark_status(eff_holdout_id, "accessed")
        panel = preprocess_features(panel, features, bars_daily=bars)
        fit_only_panel = panel.loc[panel["date"] <= pd.Timestamp(config.train_end)]
        features, dropped = prune_collinear_features(
            fit_only_panel, features, config.collinearity_threshold
        )
        lgbm = train_lightgbm_baseline(
            panel,
            features,
            train_end=config.train_end,
            prediction_start=config.test_start,
            params=config.lightgbm_params,
            normalize_target=config.normalize_target,
            require_maturity_metadata=True,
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
            normalize_target=config.normalize_target,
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
            require_maturity_metadata=True,
        )
        targets = panel.loc[
            panel["date"] >= pd.Timestamp(config.test_start), _KEYS + ["target"]
        ]
        lgbm_buf = evaluate_buffered_portfolio(
            lgbm, targets, top_k=config.top_k, buffer_k=config.buffer_k
        )
        trans_buf = evaluate_buffered_portfolio(
            transalpha, targets, top_k=config.top_k, buffer_k=config.buffer_k
        )
        n_oos_dates = max(int(targets["date"].nunique()), 2)
        metrics = {
            "lightgbm": evaluate_stratified_ic(lgbm, targets),
            "transalpha": evaluate_stratified_ic(transalpha, targets),
            "lightgbm_buffered": lgbm_buf,
            "transalpha_buffered": trans_buf,
            "transalpha_dsr": deflated_sharpe_ratio(
                float(trans_buf["net_sharpe"]),
                n_obs=n_oos_dates,
                num_trials=config.num_trials,
            ),
            "dropped_features": dropped,
        }
        from execution.broker import SimBroker
        from research.cross_sectional_backtest import CrossSectionalBacktest
        from strategies.stock.transalpha.backtest import TransAlphaTopKStrategy

        from execution.fee_model import FeeModel

        test_bars = bars.copy()
        test_bars["date"] = pd.to_datetime(test_bars["date"])
        test_bars = test_bars.loc[
            (test_bars["date"] >= pd.Timestamp(config.test_start))
            & (test_bars["date"] <= pd.Timestamp(config.test_end))
        ].copy()
        bt_dates = sorted(test_bars["date"].dt.date.unique().tolist())
        fee_model = FeeModel()
        if len(bt_dates) >= 2:
            broker = SimBroker(
                {"initial_cash": 1_000_000.0, "bars": test_bars, "risk": {}}
            )
            strat = TransAlphaTopKStrategy(
                transalpha, top_k=config.top_k, rebalance_freq=config.rebalance_freq
            )
            bt = CrossSectionalBacktest(broker)
            bt_results = bt.run(strat, test_bars, bt_dates, defer_fills=True)
            fills_df = extract_actual_fills(bt_results, fee_model=fee_model)
            nav_series = bt.nav_series
        else:
            fills_df = extract_actual_fills([])
            nav_series = pd.Series(dtype="float64")

        manifest = freeze_manifest(
            commit=resolve_git_commit(),
            universe_asof=str(config.test_end),
            features=tuple(features),
            data_version=compute_data_snapshot_digest(panel, bars, features),
            folds={
                "train": [config.train_start, config.train_end],
                "val": [config.val_start, config.val_end],
                "test": [config.test_start, config.test_end],
            },
            label="forward_open_return_1d",
            costs=fee_model_cost_dict(),
            seeds=(int(config.lightgbm_params.get("random_state", 7)),),
            model_name="TransAlpha",
            feature_family=str(config.mode),
            architecture_preset=config.architecture_preset,
            effective_config=config.to_effective_dict(),
            split_tag=args.split_tag,
        )
        run_id = new_run_id(manifest, args.experiment_id, str(config.mode))
        if guard is not None and eff_holdout_id is not None:
            guard.attach_run_ids(eff_holdout_id, run_id=run_id, run_ids=[run_id])
        path = save_experiment_run(
            args.store_dir,
            run_id,
            manifest,
            config.to_effective_dict(),
            transalpha,
            fills_df,
            nav_series,
            metrics,
        )
        if guard is not None and eff_holdout_id is not None:
            guard.mark_status(
                eff_holdout_id,
                "completed",
                run_id=run_id,
                run_ids=[run_id],
            )
        logger.info("TransAlpha experiment saved to %s", path)
    except Exception:
        if guard is not None and eff_holdout_id is not None:
            guard.mark_status(eff_holdout_id, "interrupted")
        raise


if __name__ == "__main__":
    main()
