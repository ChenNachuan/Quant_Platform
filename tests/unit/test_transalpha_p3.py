"""Unit tests for P3 TransAlpha upgrades, convex index enhancement, and G18 integrity gate."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import torch

from execution.index_enhancement import (
    IndexEnhancementConfig,
    optimize_index_enhancement_weights,
)
from research.ml.integrity import verify_panel_integrity
from research.ml.transalpha import (
    CrossSectionalDenoising,
    TransAlphaConfig,
    TransAlphaHybridLoss,
    TransAlphaModel,
    _isotonic_soft_rank,
)


def test_grouped_soft_threshold_csd_and_small_group_fallback() -> None:
    csd = CrossSectionalDenoising(
        num_features=2, tau=0.1, use_soft_threshold=True, min_group_size=10
    )
    # Group 0 has 12 stocks with mean 10.0; Group 1 has 2 stocks (<10) -> fallback to global mean
    x = torch.zeros((14, 3, 2))
    x[:12] = 10.0
    x[12:] = -2.0
    group_ids = torch.tensor([0] * 12 + [1] * 2)
    out = csd(x, group_ids=group_ids)
    # Group 0 stocks are all identical -> alpha = 0 -> out[:12] == beta_group0 * s_beta = 10.0
    assert torch.allclose(out[:12], torch.full((12, 3, 2), 10.0), atol=1e-5)
    # Group 1 falls back to global mean (~8.2857), so alpha = -2 - 8.2857 != 0
    assert not torch.allclose(out[12:], torch.full((2, 3, 2), -2.0), atol=1e-2)


def test_isotonic_soft_rank_exact_and_gradcheck() -> None:
    vals = torch.tensor([3.0, 1.0, 2.0, 4.0], dtype=torch.float64, requires_grad=True)
    ranks = _isotonic_soft_rank(vals, 0.1)
    assert torch.allclose(
        ranks, torch.tensor([3.0, 1.0, 2.0, 4.0], dtype=torch.float64), atol=1e-4
    )

    # Slightly overlapping values so PAV has non-trivial blocks and non-zero gradients
    vals2 = torch.tensor([1.0, 1.2, 1.1, 2.5], dtype=torch.float64, requires_grad=True)
    assert torch.autograd.gradcheck(
        lambda v: _isotonic_soft_rank(v, 1.0), (vals2,), eps=1e-5, atol=1e-3
    )


def test_multi_horizon_regime_transalpha_forward_and_loss() -> None:
    cfg = TransAlphaConfig(
        num_features=6,
        seq_len=5,
        d_model=16,
        bottleneck_dim=8,
        activation="gelu",
        pool_mode="last_max_min",
        use_temporal_decay=True,
        head_type="rankglu",
        use_grouped_csd=True,
        use_soft_threshold=True,
        ranking_method="isotonic",
        regime_dim=4,
        horizons=(1, 3, 5),
        horizon_weights=(0.6, 0.25, 0.15),
    )
    model = TransAlphaModel(cfg)
    loss_fn = TransAlphaHybridLoss(cfg)
    x = torch.randn(24, 5, 6)
    g = torch.tensor([0] * 12 + [1] * 12)
    regime = torch.randn(4)
    preds = model(x, group_ids=g, regime=regime)
    assert preds.shape == (24, 3)
    targets = torch.randn(24, 3)
    loss = loss_fn(preds, targets, model=model)
    assert torch.isfinite(loss)
    loss.backward()


def test_convex_index_enhancement_constraints_and_masks() -> None:
    rng = np.random.default_rng(7)
    n = 60
    alpha = rng.normal(0.0, 1.0, size=n)
    wb = np.full(n, 1.0 / n)
    wp = wb.copy()
    industries = np.repeat(np.arange(6), 10)
    z_mcap = rng.normal(0.0, 1.0, size=n)
    suspended = np.zeros(n, dtype=bool)
    suspended[0] = True
    limit_up = np.zeros(n, dtype=bool)
    limit_up[1] = True
    limit_down = np.zeros(n, dtype=bool)
    limit_down[2] = True

    cfg = IndexEnhancementConfig(
        max_weight=0.04,
        max_industry_dev=0.01,
        max_mcap_dev=0.05,
        max_turnover=0.30,
    )
    w, status = optimize_index_enhancement_weights(
        alpha,
        wb,
        wp,
        industries=industries,
        z_mcap=z_mcap,
        suspended=suspended,
        limit_up=limit_up,
        limit_down=limit_down,
        config=cfg,
    )
    assert status == "optimal"
    assert abs(np.sum(w) - 1.0) < 1e-6
    assert np.all(w >= -1e-9)
    assert np.all(w <= cfg.max_weight + 1e-6)
    assert abs(w[0] - wp[0]) < 1e-8  # suspended frozen
    assert w[1] <= wp[1] + 1e-8  # limit_up cannot buy
    assert w[2] >= wp[2] - 1e-8  # limit_down cannot sell
    assert np.sum(np.abs(w - wp)) <= cfg.max_turnover + 1e-6
    for ind in range(6):
        m = industries == ind
        assert abs(np.sum(w[m] - wb[m])) <= cfg.max_industry_dev + 1e-6
    assert abs(np.dot(w - wb, z_mcap)) <= cfg.max_mcap_dev + 1e-6


def test_g18_integrity_gate() -> None:
    df = pd.DataFrame(
        {
            "date": pd.to_datetime(["2025-01-02", "2025-01-02", "2025-01-03"]),
            "ticker": ["000001.SZ", "000002.SZ", "000001.SZ"],
            "f1": [0.1, 0.2, -0.1],
            "target_date": pd.to_datetime(["2025-01-03", "2025-01-03", "2025-01-06"]),
        }
    )
    rep = verify_panel_integrity(df, ["f1"], target_date_col="target_date")
    assert rep.row_count == 3 and rep.n_dates == 2

    bad_leak = df.copy()
    bad_leak.loc[0, "target_date"] = pd.Timestamp("2025-01-02")
    with pytest.raises(ValueError, match="lookahead leakage"):
        verify_panel_integrity(bad_leak, ["f1"], target_date_col="target_date")

    bad_dup = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError, match="duplicate"):
        verify_panel_integrity(bad_dup, ["f1"])
