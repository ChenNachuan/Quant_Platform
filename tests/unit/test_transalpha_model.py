"""Contracts for TransAlpha's configurable temporal architecture."""

from __future__ import annotations

import pytest
import torch

from research.ml import (
    SmartPooling,
    TemporalAttentionGating,
    TransAlphaConfig,
    TransAlphaModel,
)


@pytest.mark.parametrize(
    ("activation", "expected_type"),
    [("relu", torch.nn.ReLU), ("gelu", torch.nn.GELU), ("silu", torch.nn.SiLU)],
)
def test_model_supports_all_configured_activation_modes(
    activation: str, expected_type: type[torch.nn.Module]
) -> None:
    model = TransAlphaModel(
        TransAlphaConfig(
            num_features=3,
            seq_len=4,
            d_model=8,
            bottleneck_dim=5,
            dropout=0.0,
            activation=activation,  # type: ignore[arg-type]
        )
    )

    prediction = model(torch.randn(2, 4, 3))

    assert prediction.shape == (2, 1)
    assert isinstance(model.encoder[2], expected_type)
    assert isinstance(model.head.activation, expected_type)


def test_last_max_min_pooling_has_three_model_widths() -> None:
    z = torch.tensor([[[1.0, 5.0], [3.0, 2.0], [2.0, 7.0]]])

    pooled = SmartPooling("last_max_min")(z)
    model = TransAlphaModel(
        TransAlphaConfig(
            num_features=2,
            seq_len=3,
            d_model=4,
            bottleneck_dim=7,
            pool_mode="last_max_min",
        )
    )

    torch.testing.assert_close(pooled, torch.tensor([[2.0, 7.0, 3.0, 7.0, 1.0, 2.0]]))
    assert pooled.shape[-1] == 3 * z.shape[-1]
    assert model.head.input_dim == 3 * model.config.d_model
    assert model.head.bottleneck_dim == 7


def test_temporal_decay_default_keeps_early_attention_non_vanishing() -> None:
    layer = TemporalAttentionGating(d_model=2, use_temporal_decay=True, decay_init=-3.5)
    with torch.no_grad():
        layer.score.weight.zero_()
        layer.score.bias.zero_()
    z = torch.ones(1, 20, 2)

    _, weights = layer(z, return_weights=True)

    assert layer.decay_raw.item() == pytest.approx(-3.5)
    # Equal content means the ratio is solely exp(-softplus(-3.5) * 19),
    # about 0.56: materially present, but appropriately less recent.
    assert 0.5 < (weights[0, 0, 0] / weights[0, -1, 0]).item() < 0.7
    torch.testing.assert_close(weights.sum(dim=1), torch.ones(1, 1))
