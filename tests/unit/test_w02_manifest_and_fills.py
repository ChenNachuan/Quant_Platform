"""W02 counterexamples: real manifest metadata, actual-only fills schema, and comparison report."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from strategies.stock.transalpha import train as train_mod
from strategies.stock.transalpha.config import ExperimentConfig
from tests.unit.test_v01_experiment_store import _synthetic_panel_and_bars


def test_w02_manifest_and_fills_exclude_rejected_and_keep_dates(
    tmp_path: Path, monkeypatch
) -> None:
    """Counterexample: manifest had commit='local' and fills lacked decision_date/fill_date."""
    panel, features, bars = _synthetic_panel_and_bars()
    monkeypatch.chdir(tmp_path)
    cfg = ExperimentConfig(
        mode="full_16f", seq_len=3, d_model=8, epochs=1, top_k=2, buffer_k=4
    )
    monkeypatch.setattr(
        ExperimentConfig, "train_start", property(lambda self: "2024-01-02")
    )
    monkeypatch.setattr(
        ExperimentConfig, "train_end", property(lambda self: "2024-02-01")
    )
    monkeypatch.setattr(
        ExperimentConfig, "val_start", property(lambda self: "2024-02-02")
    )
    monkeypatch.setattr(
        ExperimentConfig, "val_end", property(lambda self: "2024-02-12")
    )
    monkeypatch.setattr(
        ExperimentConfig, "test_start", property(lambda self: "2024-02-13")
    )
    monkeypatch.setattr(
        ExperimentConfig, "test_end", property(lambda self: "2024-02-26")
    )

    with (
        patch.object(
            train_mod, "_load_experiment_panel", return_value=(panel, features, bars)
        ),
        patch.object(train_mod, "ExperimentConfig", return_value=cfg),
    ):
        train_mod.main(
            ["--experiment-id", "w02_exp", "--store-dir", str(tmp_path / "runs")]
        )

    manifests = list((tmp_path / "runs").rglob("manifest.json"))
    assert len(manifests) == 1
    manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
    assert manifest["commit"] != "local"
    assert manifest["data_version"] != "full_16f"
    assert "commission_rate" in manifest["costs"]

    fills = pd.read_parquet(manifests[0].parent / "fills.parquet")
    expected_cols = {
        "decision_date",
        "fill_date",
        "ticker",
        "side",
        "shares",
        "price",
        "fee",
        "status",
    }
    assert expected_cols.issubset(set(fills.columns))
    if not fills.empty:
        assert not fills["status"].str.upper().eq("REJECTED").any()


def test_w02_extract_actual_fills_zero_row_schema_and_filters_rejected() -> None:
    """Zero fills must keep full schema; REJECTED records must be excluded."""
    from research.ml.experiment import ACTUAL_FILL_COLUMNS, extract_actual_fills

    empty = extract_actual_fills([])
    assert empty.empty
    assert list(empty.columns) == list(ACTUAL_FILL_COLUMNS)

    bt_results = [
        {
            "date": "2024-02-13",
            "fills": [
                {
                    "ticker": "000001.SZ",
                    "side": "BUY",
                    "shares": 100,
                    "filled_shares": 0,
                    "price": 10.0,
                    "fee": 0.0,
                    "status": "REJECTED",
                },
                {
                    "ticker": "000002.SZ",
                    "side": "BUY",
                    "shares": 100,
                    "filled_shares": 100,
                    "price": 20.0,
                    "fee": 5.0,
                    "status": "FILLED",
                    "fill_date": "2024-02-14",
                },
            ],
        }
    ]
    df = extract_actual_fills(bt_results)
    assert len(df) == 1
    assert df["ticker"].iloc[0] == "000002.SZ"
    assert df["decision_date"].iloc[0] == "2024-02-13"
    assert df["fill_date"].iloc[0] == "2024-02-14"
