"""Configuration for the reproducible TransAlpha experiment."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Literal

from factor_library.stock.amqi_slow import AMQI_SLOW_FACTOR_NAMES
from factor_library.stock.orderflow_microstructure import MICROSTRUCTURE_FACTOR_NAMES

Mode = Literal["full_16f", "l2_18f", "l2_32f", "full_32f"]
ArchitecturePreset = Literal["paper_baseline", "variant"]

BASE_FEATURES: tuple[str, ...] = (
    "close_position",
    "close_vs_vwap",
    "realized_vol",
    "realized_skew",
    "intraday_momentum",
    "amihud_intraday",
    "reversal_5d",
    "momentum_60d",
    "volatility_20d",
    "turnover_20d",
    "amihud_daily",
    "volume_ratio",
    "ep_ttm",
    "bp_ratio",
    "ln_market_cap",
    "roe_implied",
)
L2_FEATURES: tuple[str, ...] = ("ofi_daily", "trade_imbalance_daily")


@dataclass(frozen=True)
class ExperimentConfig:
    """All experiment choices, including the two fixed non-overlapping splits."""

    mode: Mode = "full_16f"
    architecture_preset: ArchitecturePreset = "variant"
    seq_len: int = 20
    collinearity_threshold: float = 0.85
    top_k: int = 50
    rebalance_freq: str = "daily"
    d_model: int = 64
    bottleneck_dim: int = 64
    dropout: float = 0.1
    tau: float = 1.0
    head_type: Literal["mlp", "rankglu"] = "rankglu"
    activation: Literal["relu", "gelu", "silu"] = "relu"
    pool_mode: Literal["last_max", "last_max_min"] = "last_max"
    use_temporal_decay: bool = False
    decay_init: float = -3.5
    use_soft_threshold: bool = False
    use_grouped_csd: bool = False
    ranking_method: Literal["pairwise", "isotonic"] = "pairwise"
    lambda_huber: float = 1.0
    lambda_corr: float = 1.0
    lambda_prod: float = 1.0
    lambda_rank: float = 0.5
    lambda_reg: float = 1e-5
    lr: float = 1e-3
    epochs: int = 20
    weight_decay: float = 1e-5
    walk_forward: bool = False
    train_years: int = 4
    step_months: int = 6
    val_days: int = 60
    purge_days: int = 2
    decay_half_life: int = 252
    early_stopping_patience: int = 5
    normalize_target: bool = True
    buffer_k: int = 150
    num_trials: int = 1
    lightgbm_params: dict[str, object] = field(
        default_factory=lambda: {
            "n_estimators": 200,
            "learning_rate": 0.05,
            "num_leaves": 31,
            "subsample": 0.8,
            "colsample_bytree": 0.8,
            "random_state": 7,
            "verbosity": -1,
        }
    )

    def __post_init__(self) -> None:
        if self.mode not in ("full_16f", "l2_18f", "l2_32f", "full_32f"):
            raise ValueError(
                "mode must be 'full_16f', 'l2_18f', 'l2_32f', or 'full_32f'"
            )
        if self.seq_len < 2 or self.top_k < 1 or self.epochs < 1:
            raise ValueError("seq_len >= 2, top_k >= 1, and epochs >= 1 are required")
        if self.activation not in ("relu", "gelu", "silu"):
            raise ValueError("activation must be relu, gelu, or silu")
        if self.pool_mode not in ("last_max", "last_max_min"):
            raise ValueError("pool_mode must be last_max or last_max_min")
        if (
            self.train_years < 1
            or self.step_months < 1
            or self.val_days < 1
            or self.purge_days < 0
            or self.decay_half_life < 1
            or self.early_stopping_patience < 1
        ):
            raise ValueError(
                "walk-forward settings must be positive (except purge_days)"
            )
        if not 0 < self.collinearity_threshold <= 1:
            raise ValueError("collinearity_threshold must be in (0, 1]")
        if self.rebalance_freq not in ("daily", "weekly", "monthly"):
            raise ValueError("rebalance_freq must be daily, weekly, or monthly")
        if self.architecture_preset not in ("paper_baseline", "variant"):
            raise ValueError(
                "architecture_preset must be 'paper_baseline' or 'variant'"
            )
        if self.architecture_preset == "paper_baseline":
            non_paper = []
            if self.head_type != "mlp":
                non_paper.append(f"head_type={self.head_type!r}")
            if self.activation != "relu":
                non_paper.append(f"activation={self.activation!r}")
            if self.pool_mode != "last_max":
                non_paper.append(f"pool_mode={self.pool_mode!r}")
            if self.use_temporal_decay:
                non_paper.append("use_temporal_decay=True")
            if self.use_soft_threshold:
                non_paper.append("use_soft_threshold=True")
            if self.use_grouped_csd:
                non_paper.append("use_grouped_csd=True")
            if self.ranking_method != "pairwise":
                non_paper.append(f"ranking_method={self.ranking_method!r}")
            if abs(self.tau - 1e-3) > 1e-12:
                non_paper.append(f"tau={self.tau}")
            if non_paper:
                raise ValueError(
                    "architecture_preset='paper_baseline' cannot enable variant options: "
                    + ", ".join(non_paper)
                )

    @classmethod
    def paper_baseline(cls, *, mode: Mode = "full_16f") -> ExperimentConfig:
        """Return the exact paper-baseline configuration (IJCAI-26)."""
        return cls(
            mode=mode,
            architecture_preset="paper_baseline",
            tau=1e-3,
            head_type="mlp",
            activation="relu",
            pool_mode="last_max",
            use_temporal_decay=False,
            use_soft_threshold=False,
            use_grouped_csd=False,
            ranking_method="pairwise",
            lambda_rank=0.4,
            lambda_huber=0.05,
            lambda_corr=0.4,
            lambda_prod=0.1,
            lambda_reg=1e-5,
            normalize_target=False,
        )

    def to_effective_dict(self) -> dict[str, Any]:
        """Return the full resolved effective configuration dictionary."""
        return asdict(self)

    @property
    def feature_names(self) -> tuple[str, ...]:
        if self.mode == "l2_18f":
            return BASE_FEATURES + L2_FEATURES
        if self.mode == "l2_32f":
            return BASE_FEATURES + MICROSTRUCTURE_FACTOR_NAMES
        if self.mode == "full_32f":
            return BASE_FEATURES + AMQI_SLOW_FACTOR_NAMES
        return BASE_FEATURES

    @property
    def train_start(self) -> str:
        return "2018-01-01" if self.mode in ("full_16f", "full_32f") else "2025-01-02"

    @property
    def train_end(self) -> str:
        return "2022-12-31" if self.mode in ("full_16f", "full_32f") else "2025-04-30"

    @property
    def val_start(self) -> str:
        return "2023-01-01" if self.mode in ("full_16f", "full_32f") else "2025-05-01"

    @property
    def val_end(self) -> str:
        return "2023-12-31" if self.mode in ("full_16f", "full_32f") else "2025-05-31"

    @property
    def test_start(self) -> str:
        return "2024-01-01" if self.mode in ("full_16f", "full_32f") else "2025-06-01"

    @property
    def test_end(self) -> str:
        return "2026-11-27" if self.mode in ("full_16f", "full_32f") else "2025-06-30"
