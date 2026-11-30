"""Model store and deterministic scorer (LightGBM + exact TreeSHAP contributions).

Phase 5 keeps model versions in a file store (``.data/models/<name>/<version>/``: the LightGBM model text and
its metadata, plus a ``champion`` pointer); Phase 6 moves registration and the approval gate to MLflow (ADR
0014). Either way a decision logs the model's name, version and SHA-256 of its bytes, and scoring is
deterministic (one thread, the same model text): re-scoring a logged vector gives a bit-identical score (S7).
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np

ROOT = Path(__file__).resolve().parents[3]
MODELS = ROOT / ".data" / "models"
SCORER_VERSION = "pulse-scorer/1 (lightgbm " + lgb.__version__ + ")"


@dataclass(frozen=True)
class ModelMeta:
    name: str
    version: str
    sha256: str
    features: tuple[str, ...]
    params: dict[str, Any]
    metrics: dict[str, Any]


class ModelStore:
    """Versions under ``root/<name>/<version>/{model.txt,meta.json}``; ``root/<name>/champion`` names one."""

    def __init__(self, root: Path = MODELS) -> None:
        self.root = root

    def save(self, name: str, model_text: str, features: list[str], params: dict[str, Any],
             metrics: dict[str, Any]) -> ModelMeta:  # fmt: skip
        data = model_text.encode()
        sha = hashlib.sha256(data).hexdigest()
        versions = self.versions(name)
        for v in versions:  # identical bytes: the same version (training is deterministic)
            if self.meta(name, v).sha256 == sha:
                return self.meta(name, v)
        version = str(max((int(v) for v in versions), default=0) + 1)
        d = self.root / name / version
        d.mkdir(parents=True, exist_ok=True)
        (d / "model.txt").write_bytes(data)
        meta = ModelMeta(name, version, sha, tuple(features), params, metrics)
        (d / "meta.json").write_text(json.dumps(meta.__dict__, indent=2, default=list) + "\n")
        return meta

    def put(self, name: str, version: str, model_text: str, *, features: list[str], params: dict[str, Any],
            metrics: dict[str, Any]) -> ModelMeta:  # fmt: skip
        """Store a version under a given number (a registry version being cached locally)."""
        data = model_text.encode()
        d = self.root / name / version
        d.mkdir(parents=True, exist_ok=True)
        (d / "model.txt").write_bytes(data)
        meta = ModelMeta(name, version, hashlib.sha256(data).hexdigest(), tuple(features), params, metrics)
        (d / "meta.json").write_text(json.dumps(meta.__dict__, indent=2, default=list) + "\n")
        return meta

    def versions(self, name: str) -> list[str]:
        d = self.root / name
        return sorted((p.name for p in d.iterdir() if p.is_dir() and p.name.isdigit()), key=int) if d.exists() else []

    def meta(self, name: str, version: str) -> ModelMeta:
        m = json.loads((self.root / name / version / "meta.json").read_text())
        return ModelMeta(m["name"], m["version"], m["sha256"], tuple(m["features"]), m["params"], m["metrics"])

    def model_text(self, name: str, version: str) -> str:
        data = (self.root / name / version / "model.txt").read_bytes()
        if hashlib.sha256(data).hexdigest() != self.meta(name, version).sha256:
            raise ValueError(f"model {name}/{version}: bytes do not match the recorded SHA-256")
        return data.decode()

    def set_champion(self, name: str, version: str) -> None:
        (self.root / name / "champion").write_text(version + "\n")

    def champion(self, name: str) -> str | None:
        p = self.root / name / "champion"
        return p.read_text().strip() if p.exists() else None


class Scorer:
    """One model version, loaded from its exact bytes; scores one vector at a time with one thread."""

    def __init__(self, store: ModelStore, name: str, version: str) -> None:
        self.meta = store.meta(name, version)
        self.booster = lgb.Booster(model_str=store.model_text(name, version))
        self.features = self.meta.features

    def row(self, vector: dict[str, float | None]) -> np.ndarray:
        vals = [vector.get(f) for f in self.features]
        return np.array([[math.nan if v is None else float(v) for v in vals]], dtype=np.float64)

    def score(self, vector: dict[str, float | None], top_k: int = 5) -> tuple[float, list[tuple[str, float]]]:
        x = self.row(vector)
        p = float(self.booster.predict(x, num_threads=1)[0])
        contrib = self.booster.predict(x, pred_contrib=True, num_threads=1)[0]  # TreeSHAP, bias last
        pairs = sorted(zip(self.features, (float(c) for c in contrib[:-1]), strict=True),
                       key=lambda kv: (-abs(kv[1]), kv[0]))  # fmt: skip
        return p, pairs[:top_k]
