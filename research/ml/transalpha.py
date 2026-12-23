"""TransAlpha components for cross-sectional stock-return forecasting.

Each model batch is one decision-date cross section.  The sequence dimension is
strictly historical for every ticker, which keeps the model compatible with the
T+1-open execution convention used by the platform.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any, Literal, Sequence

import numpy as np
import pandas as pd
import torch
from torch import Tensor, nn
from torch.nn import functional as F
from torch.utils.data import Dataset

__all__ = [
    "CrossSectionalDenoising",
    "CrossSectionalSequenceDataset",
    "RankGLUHead",
    "SmartPooling",
    "TemporalAttentionGating",
    "TransAlphaConfig",
    "TransAlphaHybridLoss",
    "TransAlphaModel",
]


ActivationName = Literal["relu", "gelu", "silu"]
PoolMode = Literal["last_max", "last_max_min"]


@dataclass(frozen=True)
class TransAlphaConfig:
    """Hyperparameters for :class:`TransAlphaModel` and its hybrid loss."""

    num_features: int
    seq_len: int = 20
    d_model: int = 64
    bottleneck_dim: int = 64
    dropout: float = 0.1
    tau: float = 1.0
    huber_delta: float = 1.0
    lambda_huber: float = 1.0
    lambda_corr: float = 1.0
    lambda_prod: float = 1.0
    lambda_rank: float = 0.5
    lambda_reg: float = 1e-5
    activation: ActivationName = "relu"
    pool_mode: PoolMode = "last_max"
    use_temporal_decay: bool = False
    decay_init: float = -3.5
    head_type: Literal["mlp", "rankglu"] = "rankglu"
    use_grouped_csd: bool = False
    min_group_size: int = 10
    use_soft_threshold: bool = False
    ranking_method: Literal["pairwise", "isotonic"] = "pairwise"
    isotonic_reg_strength: float = 1.0
    regime_dim: int = 0
    horizons: tuple[int, ...] = (1,)
    horizon_weights: tuple[float, ...] = (1.0,)


def _activation(name: ActivationName) -> nn.Module:
    """Return a fresh activation module after validating its stable API name."""
    activations: dict[str, type[nn.Module]] = {
        "relu": nn.ReLU,
        "gelu": nn.GELU,
        "silu": nn.SiLU,
    }
    try:
        return activations[name]()
    except KeyError as error:
        raise ValueError(
            f"activation must be one of ('relu', 'gelu', 'silu'), got {name!r}"
        ) from error


class CrossSectionalDenoising(nn.Module):
    """Separate date-level (or group-level) common exposure from stock residuals."""

    def __init__(
        self,
        num_features: int,
        tau: float = 1.0,
        *,
        use_soft_threshold: bool = False,
        min_group_size: int = 10,
    ) -> None:
        super().__init__()
        if num_features <= 0:
            raise ValueError("num_features must be positive")
        if tau < 0:
            raise ValueError("tau must be non-negative")
        if min_group_size < 1:
            raise ValueError("min_group_size must be >= 1")
        self.tau = tau
        self.use_soft_threshold = use_soft_threshold
        self.min_group_size = min_group_size
        self.s_alpha = nn.Parameter(torch.ones(1, 1, num_features))
        self.s_beta = nn.Parameter(torch.ones(1, 1, num_features))
        if use_soft_threshold:
            init_val = math.log(math.expm1(max(tau, 1e-3)))
            self.tau_raw = nn.Parameter(torch.full((1, 1, num_features), init_val))

    def _compute_beta(self, x: Tensor, group_ids: Tensor | None) -> Tensor:
        beta_mkt = x.mean(dim=0, keepdim=True)
        if group_ids is None:
            return beta_mkt
        if group_ids.ndim != 1 or group_ids.size(0) != x.size(0):
            raise ValueError(
                f"group_ids must have shape ({x.size(0)},), got {tuple(group_ids.shape)}"
            )
        valid = group_ids >= 0
        if not torch.any(valid):
            return beta_mkt
        g_valid = group_ids[valid].to(dtype=torch.long)
        n_groups = int(g_valid.max().item()) + 1
        b, seq_len, d = x.shape
        sums = x.new_zeros((n_groups, seq_len, d))
        sums.index_add_(0, g_valid, x[valid])
        counts = x.new_zeros((n_groups,), dtype=torch.long)
        counts.index_add_(0, g_valid, torch.ones_like(g_valid))
        group_means = sums / counts.clamp_min(1).view(n_groups, 1, 1).to(dtype=x.dtype)
        safe_g = group_ids.clamp_min(0).to(dtype=torch.long)
        use_group = valid & (counts[safe_g] >= self.min_group_size)
        beta = torch.where(
            use_group.view(b, 1, 1),
            group_means[safe_g],
            beta_mkt.expand(b, seq_len, d),
        )
        return beta

    def forward(
        self,
        x: Tensor,
        group_ids: Tensor | None = None,
        alpha_mod: Tensor | None = None,
    ) -> Tensor:
        """Denoise ``x`` of shape ``[cross_section, sequence, feature]``."""
        if x.ndim != 3:
            raise ValueError(f"x must have shape [B, L, D], got {tuple(x.shape)}")
        if x.size(-1) != self.s_alpha.size(-1):
            raise ValueError(
                f"expected {self.s_alpha.size(-1)} features, got {x.size(-1)}"
            )

        beta = self._compute_beta(x, group_ids)
        alpha = x - beta
        s_alpha = self.s_alpha if alpha_mod is None else self.s_alpha * alpha_mod
        if self.use_soft_threshold:
            tau_d = F.softplus(self.tau_raw)
            alpha_scaled = torch.sign(alpha) * F.relu(alpha.abs() - tau_d) * s_alpha
        else:
            mask = (alpha.abs() > self.tau).to(dtype=x.dtype)
            alpha_scaled = alpha * (s_alpha * mask + (1.0 - mask))
        beta_scaled = beta * self.s_beta
        return alpha_scaled + beta_scaled


class TemporalAttentionGating(nn.Module):
    """Single-head temporal attention with optional learnable recency decay."""

    def __init__(
        self,
        d_model: int,
        use_temporal_decay: bool = False,
        decay_init: float = -3.5,
    ) -> None:
        super().__init__()
        if d_model <= 0:
            raise ValueError("d_model must be positive")
        self.score = nn.Linear(d_model, 1)
        self.use_temporal_decay = use_temporal_decay
        if use_temporal_decay:
            # softplus(-3.5) is about 0.03: early observations are discouraged,
            # rather than immediately erased from a normal-length history.
            self.decay_raw = nn.Parameter(torch.full((1,), decay_init))

    def forward(
        self, z: Tensor, *, return_weights: bool = False
    ) -> Tensor | tuple[Tensor, Tensor]:
        if z.ndim != 3:
            raise ValueError(f"z must have shape [B, L, d_model], got {tuple(z.shape)}")
        if z.size(-1) != self.score.in_features:
            raise ValueError(
                f"expected {self.score.in_features} model features, got {z.size(-1)}"
            )
        if z.size(1) == 0:
            raise ValueError("z must contain at least one time step")

        logits = self.score(z)
        if self.use_temporal_decay:
            dt = torch.arange(
                z.size(1) - 1,
                -1,
                -1,
                device=z.device,
                dtype=z.dtype,
            ).view(1, -1, 1)
            logits = logits - F.softplus(self.decay_raw) * dt
        weights = torch.softmax(logits, dim=1)
        gated = z * weights
        if return_weights:
            return gated, weights
        return gated


class SmartPooling(nn.Module):
    """Join the final state with extrema over the causal sequence."""

    def __init__(self, pool_mode: PoolMode = "last_max") -> None:
        super().__init__()
        if pool_mode not in ("last_max", "last_max_min"):
            raise ValueError(
                "pool_mode must be one of ('last_max', 'last_max_min'), "
                f"got {pool_mode!r}"
            )
        self.pool_mode = pool_mode

    def forward(self, z: Tensor) -> Tensor:
        if z.ndim != 3:
            raise ValueError(f"z must have shape [B, L, d_model], got {tuple(z.shape)}")
        if z.size(1) == 0:
            raise ValueError("z must contain at least one time step")
        pieces = (z[:, -1, :], z.max(dim=1).values)
        if self.pool_mode == "last_max_min":
            pieces = (*pieces, z.min(dim=1).values)
        return torch.cat(pieces, dim=-1)


class RankGLUHead(nn.Module):
    """Small gated rank-regression head with a fixed bottleneck width."""

    def __init__(
        self,
        input_dim: int,
        bottleneck_dim: int,
        dropout: float,
        activation: ActivationName = "relu",
        out_dim: int = 1,
    ) -> None:
        super().__init__()
        if input_dim <= 0 or bottleneck_dim <= 0 or out_dim <= 0:
            raise ValueError("input_dim, bottleneck_dim, and out_dim must be positive")
        if not 0.0 <= dropout < 1.0:
            raise ValueError("dropout must be in [0, 1)")
        self.input_dim = input_dim
        self.bottleneck_dim = bottleneck_dim
        self.projection = nn.Linear(input_dim, bottleneck_dim)
        self.gate = nn.Linear(input_dim, bottleneck_dim)
        self.activation = _activation(activation)
        self.dropout = nn.Dropout(dropout)
        self.output = nn.Linear(bottleneck_dim, out_dim)

    def forward(self, x: Tensor) -> Tensor:
        hidden = self.activation(self.projection(x)) * torch.sigmoid(self.gate(x))
        return self.output(self.dropout(hidden))


class TransAlphaModel(nn.Module):
    """Lightweight TransAlpha return-forecasting network."""

    def __init__(self, config: TransAlphaConfig) -> None:
        super().__init__()
        if config.num_features <= 0:
            raise ValueError("num_features must be positive")
        if config.seq_len <= 0:
            raise ValueError("seq_len must be positive")
        if config.d_model <= 0 or config.bottleneck_dim <= 0:
            raise ValueError("d_model and bottleneck_dim must be positive")
        if not 0.0 <= config.dropout < 1.0:
            raise ValueError("dropout must be in [0, 1)")
        # Validate dataclass values before creating modules, so malformed values
        # fail at construction rather than on the first forward pass.
        _activation(config.activation)
        SmartPooling(config.pool_mode)

        self.config = config
        if len(config.horizons) != len(config.horizon_weights) or not config.horizons:
            raise ValueError(
                "horizons and horizon_weights must have matching non-empty length"
            )
        self.csd = CrossSectionalDenoising(
            config.num_features,
            config.tau,
            use_soft_threshold=config.use_soft_threshold,
            min_group_size=config.min_group_size,
        )
        self.regime_net: nn.Module | None = None
        if config.regime_dim > 0:
            hidden_r = max(16, config.d_model // 2)
            self.regime_net = nn.Sequential(
                nn.Linear(config.regime_dim, hidden_r),
                _activation(config.activation),
                nn.Linear(hidden_r, config.num_features),
            )
        self.encoder = nn.Sequential(
            nn.Linear(config.num_features, config.d_model),
            nn.LayerNorm(config.d_model),
            _activation(config.activation),
            nn.Dropout(config.dropout),
        )
        self.temporal_gating = TemporalAttentionGating(
            config.d_model,
            use_temporal_decay=config.use_temporal_decay,
            decay_init=config.decay_init,
        )
        self.pooling = SmartPooling(config.pool_mode)
        head_in_dim = (3 if config.pool_mode == "last_max_min" else 2) * config.d_model
        out_dim = len(config.horizons)
        if config.head_type == "rankglu":
            self.head: nn.Module = RankGLUHead(
                head_in_dim,
                bottleneck_dim=config.bottleneck_dim,
                dropout=config.dropout,
                activation=config.activation,
                out_dim=out_dim,
            )
        elif config.head_type == "mlp":
            self.head = nn.Sequential(
                nn.Linear(head_in_dim, config.d_model),
                _activation(config.activation),
                nn.Dropout(config.dropout),
                nn.Linear(config.d_model, out_dim),
            )
        else:
            raise ValueError(f"Unsupported head_type: {config.head_type!r}")

    def forward(
        self,
        x: Tensor,
        group_ids: Tensor | None = None,
        regime: Tensor | None = None,
    ) -> Tensor:
        if x.ndim != 3:
            raise ValueError(f"x must have shape [B, L, D], got {tuple(x.shape)}")
        if x.size(1) != self.config.seq_len:
            raise ValueError(
                f"expected sequence length {self.config.seq_len}, got {x.size(1)}"
            )
        alpha_mod: Tensor | None = None
        if self.regime_net is not None and regime is not None:
            r = regime.unsqueeze(0) if regime.ndim == 1 else regime
            mod = 1.0 + torch.tanh(self.regime_net(r))
            alpha_mod = mod.unsqueeze(1)
        g_ids = group_ids if self.config.use_grouped_csd else None
        z = self.encoder(self.csd(x, group_ids=g_ids, alpha_mod=alpha_mod))
        z = self.temporal_gating(z)
        return self.head(self.pooling(z))


def _pearson_corr(prediction: Tensor, target: Tensor, eps: float = 1e-8) -> Tensor:
    """Finite Pearson correlation, returning zero for a zero-variance input."""
    prediction = prediction.reshape(-1)
    target = target.reshape(-1)
    if prediction.numel() < 2:
        return prediction.new_zeros(())
    prediction = prediction - prediction.mean()
    target = target - target.mean()
    denominator = prediction.norm() * target.norm()
    return (prediction * target).sum() / denominator.clamp_min(eps)


def _soft_rank(values: Tensor, temperature: float = 1.0) -> Tensor:
    """Differentiable ascending ranks based on pairwise logistic comparisons."""
    values = values.reshape(-1)
    if values.numel() < 2:
        return torch.ones_like(values)
    differences = (values.unsqueeze(0) - values.unsqueeze(1)) / temperature
    return 1.0 + torch.sigmoid(differences).sum(dim=1) - 0.5


def _pav_isotonic(y: np.ndarray) -> tuple[np.ndarray, list[tuple[int, int]]]:
    """Pool Adjacent Violators (PAV) algorithm for L2 isotonic regression."""
    n = len(y)
    # Each block: [start, end_exclusive, sum_val, count]
    blocks: list[list[float]] = []
    for i in range(n):
        blocks.append([i, i + 1, float(y[i]), 1.0])
        while len(blocks) >= 2:
            b1 = blocks[-2]
            b2 = blocks[-1]
            if b1[2] / b1[3] > b2[2] / b2[3]:
                b1[1] = b2[1]
                b1[2] += b2[2]
                b1[3] += b2[3]
                blocks.pop()
            else:
                break
    out = np.empty(n, dtype=y.dtype)
    spans: list[tuple[int, int]] = []
    for s, e, total, cnt in blocks:
        si, ei = int(s), int(e)
        out[si:ei] = total / cnt
        spans.append((si, ei))
    return out, spans


class _IsotonicSoftRank(torch.autograd.Function):
    """O(B log B) differentiable soft rank via L2 permutahedron projection."""

    @staticmethod
    def forward(ctx: Any, values: Tensor, reg_strength: float) -> Tensor:
        v = values.reshape(-1)
        n = v.numel()
        if n < 2:
            ctx.spans = []
            ctx.perm = None
            ctx.reg_strength = reg_strength
            ctx.shape = values.shape
            return torch.ones_like(values)
        perm = torch.argsort(v, stable=True)
        v_sorted = v[perm] / reg_strength
        w = torch.arange(1, n + 1, device=v.device, dtype=v.dtype)
        y_np = (v_sorted - w).detach().cpu().numpy()
        v_iso_np, spans = _pav_isotonic(y_np)
        v_iso = torch.from_numpy(v_iso_np).to(device=v.device, dtype=v.dtype)
        r_sorted = v_sorted - v_iso
        r = torch.empty_like(r_sorted)
        r[perm] = r_sorted
        ctx.spans = spans
        ctx.perm = perm
        ctx.reg_strength = reg_strength
        ctx.shape = values.shape
        return r.reshape(values.shape)

    @staticmethod
    def backward(ctx: Any, grad_output: Tensor) -> tuple[Tensor, None]:
        if ctx.perm is None:
            return torch.zeros_like(grad_output), None
        g_sorted = grad_output.reshape(-1)[ctx.perm].clone()
        for s, e in ctx.spans:
            if e - s > 1:
                g_sorted[s:e] = g_sorted[s:e] - g_sorted[s:e].mean()
            else:
                g_sorted[s:e] = 0.0
        g_sorted = g_sorted / ctx.reg_strength
        g_out = torch.empty_like(g_sorted)
        g_out[ctx.perm] = g_sorted
        return g_out.reshape(ctx.shape), None


def _isotonic_soft_rank(values: Tensor, reg_strength: float = 1.0) -> Tensor:
    """O(B log B) differentiable ascending soft ranks."""
    return _IsotonicSoftRank.apply(values, reg_strength)


def _soft_spearman_corr(
    prediction: Tensor,
    target: Tensor,
    max_samples: int = 512,
    *,
    method: Literal["pairwise", "isotonic"] = "pairwise",
    reg_strength: float = 1.0,
) -> Tensor:
    """Pearson correlation of differentiable soft ranks."""
    pred_flat = prediction.reshape(-1)
    targ_flat = target.reshape(-1)
    if method == "isotonic":
        return _pearson_corr(
            _isotonic_soft_rank(pred_flat, reg_strength),
            _isotonic_soft_rank(targ_flat, reg_strength),
        )
    if pred_flat.numel() > max_samples:
        idx = torch.randperm(pred_flat.numel(), device=pred_flat.device)[:max_samples]
        pred_flat = pred_flat[idx]
        targ_flat = targ_flat[idx]
    return _pearson_corr(_soft_rank(pred_flat), _soft_rank(targ_flat))


class TransAlphaHybridLoss(nn.Module):
    """Huber, correlation, product, ranking, and optional L2 hybrid objective."""

    def __init__(self, config: TransAlphaConfig | None = None, **kwargs: Any) -> None:
        super().__init__()
        values: dict[str, Any] = {
            "huber_delta": 1.0,
            "lambda_huber": 1.0,
            "lambda_corr": 1.0,
            "lambda_prod": 1.0,
            "lambda_rank": 0.5,
            "lambda_reg": 1e-5,
            "ranking_method": "pairwise",
            "isotonic_reg_strength": 1.0,
            "horizon_weights": (1.0,),
        }
        if config is not None:
            values.update({name: getattr(config, name) for name in values})
        unknown = set(kwargs).difference(values)
        if unknown:
            raise TypeError(f"unexpected keyword arguments: {sorted(unknown)}")
        values.update(kwargs)
        if values["huber_delta"] <= 0:
            raise ValueError("huber_delta must be positive")
        self.huber_delta = float(values["huber_delta"])
        self.lambda_huber = float(values["lambda_huber"])
        self.lambda_corr = float(values["lambda_corr"])
        self.lambda_prod = float(values["lambda_prod"])
        self.lambda_rank = float(values["lambda_rank"])
        self.lambda_reg = float(values["lambda_reg"])
        self.ranking_method: Literal["pairwise", "isotonic"] = values["ranking_method"]
        self.isotonic_reg_strength = float(values["isotonic_reg_strength"])
        self.horizon_weights: tuple[float, ...] = tuple(values["horizon_weights"])

    @staticmethod
    def _pairwise_rank_loss(prediction: Tensor, target: Tensor) -> Tensor:
        """Ranking loss over at most 2,048 deterministic stock pairs."""
        batch_size = prediction.numel()
        if batch_size < 2:
            return prediction.new_zeros(())
        max_pairs = 2048
        pair_count = batch_size * (batch_size - 1) // 2
        if pair_count <= max_pairs:
            indices = torch.triu_indices(
                batch_size, batch_size, 1, device=prediction.device
            )
            left, right = indices[0], indices[1]
        else:
            indices = torch.arange(max_pairs, device=prediction.device)
            left = indices.remainder(batch_size)
            offset = (
                indices.div(batch_size, rounding_mode="floor").remainder(batch_size - 1)
                + 1
            )
            right = (left + offset).remainder(batch_size)
        signed_target_gap = torch.sign(target[left] - target[right])
        margins = (prediction[left] - prediction[right]) * signed_target_gap
        return F.softplus(-margins).mean()

    def _single_horizon_loss(self, pred: Tensor, targ: Tensor) -> Tensor:
        huber = F.huber_loss(pred, targ, delta=self.huber_delta)
        corr = _pearson_corr(pred, targ)
        soft_spearman = _soft_spearman_corr(
            pred,
            targ,
            method=self.ranking_method,
            reg_strength=self.isotonic_reg_strength,
        )
        return (
            self.lambda_huber * huber
            + self.lambda_corr * (1.0 - corr)
            + self.lambda_prod * (1.0 - corr * soft_spearman)
            + self.lambda_rank * self._pairwise_rank_loss(pred, targ)
        )

    def forward(
        self, prediction: Tensor, target: Tensor, model: nn.Module | None = None
    ) -> Tensor:
        target = target.to(device=prediction.device, dtype=prediction.dtype)
        if prediction.ndim == 2 and prediction.size(1) > 1:
            if target.ndim != 2 or target.shape != prediction.shape:
                raise ValueError(
                    f"multi-horizon target must match prediction shape {tuple(prediction.shape)}, "
                    f"got {tuple(target.shape)}"
                )
            weights = self.horizon_weights
            if len(weights) != prediction.size(1):
                weights = tuple(
                    1.0 / prediction.size(1) for _ in range(prediction.size(1))
                )
            w_sum = sum(weights) or 1.0
            total = prediction.new_zeros(())
            for h_idx, w_h in enumerate(weights):
                total = total + (w_h / w_sum) * self._single_horizon_loss(
                    prediction[:, h_idx], target[:, h_idx]
                )
        else:
            pred_flat = prediction.reshape(-1)
            targ_flat = target.reshape(-1)
            if pred_flat.numel() != targ_flat.numel():
                raise ValueError(
                    "prediction and target must contain the same number of elements, "
                    f"got {pred_flat.numel()} and {targ_flat.numel()}"
                )
            if pred_flat.numel() == 0:
                raise ValueError("prediction and target must be non-empty")
            total = self._single_horizon_loss(pred_flat, targ_flat)
        if model is not None and self.lambda_reg:
            regularization = sum(
                (parameter.pow(2).sum() for parameter in model.parameters()),
                prediction.new_zeros(()),
            )
            total = total + self.lambda_reg * regularization
        return total


class CrossSectionalSequenceDataset(Dataset[tuple[Tensor, Tensor]]):
    """Build causal per-date cross-sectional sequence batches from a panel."""

    def __init__(
        self,
        panel: pd.DataFrame,
        feature_cols: Sequence[str],
        target_col: str | None = None,
        seq_len: int = 20,
        *,
        require_target: bool | None = None,
    ) -> None:
        if seq_len <= 0:
            raise ValueError("seq_len must be positive")
        if not feature_cols:
            raise ValueError("feature_cols must be non-empty")
        self.feature_cols = list(feature_cols)
        self.target_col = target_col
        self.seq_len = seq_len
        need_target = (
            (target_col is not None) if require_target is None else bool(require_target)
        )
        if need_target and target_col is None:
            raise ValueError("target_col must be provided when require_target=True")
        required = ["date", "ticker", *self.feature_cols]
        if need_target and target_col is not None:
            required.append(target_col)
        missing = [column for column in required if column not in panel.columns]
        if missing:
            raise ValueError(f"panel is missing columns {missing}")
        frame = panel[required].copy()
        frame["date"] = pd.to_datetime(frame["date"])
        if frame["date"].isna().any():
            raise ValueError("panel contains invalid dates")
        if frame.duplicated(["date", "ticker"]).any():
            raise ValueError("panel has duplicate (date, ticker) rows")
        frame = frame.sort_values(["ticker", "date"]).reset_index(drop=True)
        dates = list(frame["date"].drop_duplicates().sort_values())
        tickers = list(frame["ticker"].drop_duplicates())
        self.dates: list[pd.Timestamp] = []
        self.tickers_per_date: list[list[Any]] = []
        self._end_indices: list[int] = []
        self._valid_masks: list[np.ndarray] = []
        self._feat_grid = np.empty((0, 0, len(self.feature_cols)), dtype=np.float32)
        self._targ_grid = np.empty((0, 0), dtype=np.float32)
        if len(dates) < seq_len or not tickers:
            return

        date_index = pd.Index(dates)
        ticker_index = pd.Index(tickers)
        d_idx = date_index.get_indexer(frame["date"])
        t_idx = ticker_index.get_indexer(frame["ticker"])

        feat_grid = np.full(
            (len(dates), len(tickers), len(self.feature_cols)),
            np.nan,
            dtype=np.float32,
        )
        targ_grid = np.full((len(dates), len(tickers)), np.nan, dtype=np.float32)
        feat_grid[d_idx, t_idx] = frame[self.feature_cols].to_numpy(dtype=np.float32)
        if need_target and target_col is not None:
            targ_grid[d_idx, t_idx] = frame[target_col].to_numpy(dtype=np.float32)
        self._feat_grid = feat_grid
        self._targ_grid = targ_grid

        feat_valid = np.isfinite(feat_grid).all(axis=2)
        win_valid = np.lib.stride_tricks.sliding_window_view(
            feat_valid, seq_len, axis=0
        ).all(axis=-1)
        tickers_arr = np.asarray(tickers, dtype=object)

        for offset in range(len(dates) - seq_len + 1):
            end_index = offset + seq_len - 1
            mask = win_valid[offset]
            if need_target:
                mask = mask & np.isfinite(targ_grid[end_index])
            if mask.any():
                self.dates.append(dates[end_index])
                self.tickers_per_date.append(tickers_arr[mask].tolist())
                self._end_indices.append(end_index)
                self._valid_masks.append(mask)

    def __len__(self) -> int:
        return len(self._end_indices)

    def __getitem__(self, index: int) -> tuple[Tensor, Tensor]:
        end_index = self._end_indices[index]
        mask = self._valid_masks[index]
        start_index = end_index - self.seq_len + 1
        x_arr = np.ascontiguousarray(
            self._feat_grid[start_index : end_index + 1, mask, :].transpose(1, 0, 2)
        )
        y_arr = np.ascontiguousarray(self._targ_grid[end_index, mask])
        return torch.from_numpy(x_arr), torch.from_numpy(y_arr)

    def get_batch(self, index: int) -> tuple[pd.Timestamp, list[Any], Tensor, Tensor]:
        """Return date/ticker metadata alongside the standard Dataset item."""
        x_tensor, y_tensor = self[index]
        return (
            self.dates[index],
            self.tickers_per_date[index],
            x_tensor,
            y_tensor,
        )
