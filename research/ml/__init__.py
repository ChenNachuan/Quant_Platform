"""机器学习信号、TransAlpha 模型与时序验证工具。"""

from research.ml.transalpha import (
    CrossSectionalDenoising,
    CrossSectionalSequenceDataset,
    RankGLUHead,
    SmartPooling,
    TemporalAttentionGating,
    TransAlphaConfig,
    TransAlphaHybridLoss,
    TransAlphaModel,
)
from research.ml.walk_forward import (
    WalkForwardFold,
    build_walk_forward_folds,
    compute_time_decay_weights,
)

_SIGNAL_EXPORTS = frozenset(
    {
        "MLSignalAdapter",
        "VERDICTS",
        "build_feature_matrix",
        "ensemble_models",
        "features_hash",
        "model_id",
        "sanity_check_ml_model",
        "smooth_signal",
        "transform_bars",
        "write_experiment",
        "write_model",
    }
)


def __getattr__(name: str):
    """Lazily import signal tooling so model-only users need not load I/O deps."""
    if name not in _SIGNAL_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    from research.ml import signal

    value = getattr(signal, name)
    globals()[name] = value
    return value


__all__ = [
    "MLSignalAdapter",
    "VERDICTS",
    "build_feature_matrix",
    "ensemble_models",
    "features_hash",
    "model_id",
    "sanity_check_ml_model",
    "smooth_signal",
    "transform_bars",
    "write_experiment",
    "write_model",
    "TransAlphaConfig",
    "CrossSectionalDenoising",
    "TemporalAttentionGating",
    "SmartPooling",
    "RankGLUHead",
    "TransAlphaModel",
    "TransAlphaHybridLoss",
    "CrossSectionalSequenceDataset",
    "WalkForwardFold",
    "build_walk_forward_folds",
    "compute_time_decay_weights",
]
