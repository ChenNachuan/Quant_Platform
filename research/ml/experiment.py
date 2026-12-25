"""Experiment manifest freezing, non-overwriting run storage, and holdout guard."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any, Literal
import uuid

import pandas as pd

SplitTag = Literal["dev", "holdout"]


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

    def _load(self) -> dict[str, dict[str, str]]:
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
    ) -> None:
        """Record a holdout evaluation or fail if that frozen holdout was already used."""
        registry = self._load()
        if holdout_id in registry:
            prev = registry[holdout_id]
            raise RuntimeError(
                f"Holdout interval {holdout_id!r} ({start}..{end}) was already "
                f"evaluated by run_id={prev.get('run_id')!r}; single-evaluation guard."
            )
        registry[holdout_id] = {
            "start": str(start),
            "end": str(end),
            "run_id": str(run_id),
            "evaluated_at": datetime.now(timezone.utc).isoformat(),
        }
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(
            json.dumps(registry, indent=2, sort_keys=True),
            encoding="utf-8",
        )
