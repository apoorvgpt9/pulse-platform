"""The governed lifecycle in one place: train a candidate, evaluate it, gate it, register it, promote it.

``train_candidate`` is deterministic (same dataset, config and seed -> same model bytes -> same SHA-256).
``plant_unfair`` builds the negative control for the gate: a proxy for gender as an input and historically
biased labels (some women's clean cases labelled fraud), the kind of model the fairness check must block.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

from pulse.ml import train
from pulse.ml.config import model_config
from pulse.ml.registry import Registry

ROOT = Path(__file__).resolve().parents[3]
GENERATED = ROOT / "docs" / "_generated" / "ml"


@dataclass
class Candidate:
    name: str
    model_text: str
    sha256: str
    metrics: dict[str, Any]
    passed: bool
    reasons: list[str]
    card: dict[str, Any]
    reference: dict[str, Any]
    params: dict[str, Any]


def plant_unfair(frame: train.Frame, train_idx: np.ndarray, seed: int = 11) -> train.Frame:
    """Add a gender proxy input and bias the training labels against one group (training rows only)."""
    gender = np.array(frame.attrs["member_gender"])
    proxy = (gender == "F").astype(np.float64).reshape(-1, 1)
    y = frame.y.copy()
    rng = np.random.default_rng(seed)
    biased = train_idx[(gender[train_idx] == "F") & (y[train_idx] == 0)]
    flip = biased[rng.random(len(biased)) < 0.12]
    y[flip] = 1
    return train.Frame(frame.ids, np.hstack([frame.x, proxy]), y, frame.times, frame.attrs,
                       [*frame.features, "proxy_gender_f"], frame.label_reasons)  # fmt: skip


_FRAMES: dict[tuple[str, tuple[str, ...]], train.Frame] = {}


def train_candidate(
    cfg: dict[str, Any] | None = None,
    *,
    planted_unfair: bool = False,
    params: dict[str, Any] | None = None,
    note: str = "",
    reuse_frame: bool = True,
) -> Candidate:
    """``reuse_frame`` keeps the (deterministic) feature frame in memory between candidates of one process;
    ``False`` recomputes everything from the dataset (what the reproducibility check needs)."""
    c = dict(cfg or model_config())
    if params:
        c["params"] = dict(c["params"]) | params
    dataset = train.training_dataset(c)
    key = (str(dataset), tuple(c["features"]))
    if not reuse_frame or key not in _FRAMES:
        _FRAMES[key] = train.build_frame(dataset, c)
    frame = _FRAMES[key]
    tr, va = train.split(frame, float(c["training"]["validation_fraction"]))
    if planted_unfair:
        frame = plant_unfair(frame, tr)  # biases training labels only: validation keeps the true labels
    text = train.fit(frame, tr, c)
    sha = train.sha256_text(text)
    scores = train.predict(text, frame.x[va])
    attrs = {a: [v[i] for i in va] for a, v in frame.attrs.items()}
    metrics = train.evaluate(scores, frame.y[va], attrs, c)
    passed, reasons = train.gate(metrics, c)
    reference = train.reference_distribution(frame, tr, train.predict(text, frame.x[tr]))
    card = train.model_card(
        name=str(c["governed_name"]),
        sha256=sha,
        frame=frame,
        train_idx=tr,
        val_idx=va,
        metrics=metrics,
        passed=passed,
        reasons=reasons,
        dataset=dataset,
        cfg=c,
        note=note,
    )
    return Candidate(str(c["governed_name"]), text, sha, metrics, passed, reasons, card, reference, c["params"])


def register(cand: Candidate, registry: Registry | None = None, promote: str | None = None) -> str:
    """Register (idempotently: the same bytes are the same version) and optionally promote."""
    reg = registry or Registry()
    version = reg.find(cand.name, cand.sha256) or reg.register(
        cand.name, cand.model_text, sha256=cand.sha256, card=cand.card, evaluation=_scalars(cand.metrics),
        reference=cand.reference, params=cand.params, passed=cand.passed, reasons=cand.reasons,
    )  # fmt: skip
    if promote:
        reg.set_alias(cand.name, promote, version)  # raises GateRefusedError if the gate failed
    return version


def _scalars(m: dict[str, Any]) -> dict[str, Any]:
    out = {k: v for k, v in m.items() if isinstance(v, int | float)}
    for point, per_attr in m.get("fairness_points", {}).items():
        for attr, f in per_attr.items():
            out[f"fpr_gap_{attr}_{point}"] = f["fpr_gap"]
    return out


def write_report(cand: Candidate, version: str | None, label: str) -> Path:
    GENERATED.mkdir(parents=True, exist_ok=True)
    out = GENERATED / f"{label}.json"
    out.write_text(json.dumps({"version": version, "sha256": cand.sha256, "passed": cand.passed,
                               "reasons": cand.reasons, "metrics": cand.metrics,
                               "label_reasons": cand.card["training_data"]["label_reasons"],
                               "rows_train": cand.card["training_data"]["rows_train"],
                               "rows_validation": cand.card["training_data"]["rows_validation"],
                               "features": cand.card["features"]}, indent=2, default=str) + "\n")  # fmt: skip
    return out


def train_on_vectors(vectors: dict[str, dict[str, Any]], labels: dict[str, Any], times: dict[str, int],
                     attrs: dict[str, dict[str, str]], cfg: dict[str, Any] | None = None, *,
                     note: str = "") -> Candidate:  # fmt: skip
    """A candidate trained on given point-in-time vectors (e.g. read back from the offline store) with labels
    from the label policy; same fit, evaluation and gate as ``train_candidate``."""
    c = dict(cfg or model_config())
    feats = list(c["features"])
    ids = sorted((rid for rid in vectors if labels.get(rid) is not None and labels[rid].value is not None),
                 key=lambda r: (times[r], r))  # fmt: skip
    x = np.array([[np.nan if vectors[r].get(f) is None else float(vectors[r][f]) for f in feats] for r in ids],
                 dtype=np.float64)  # fmt: skip
    y = np.array([labels[r].value for r in ids], dtype=np.int32)
    reasons: dict[str, int] = {}
    for lab in labels.values():
        reasons[lab.reason] = reasons.get(lab.reason, 0) + 1
    frame = train.Frame(ids, x, y, np.array([times[r] for r in ids]),
                        {a: [attrs[r][a] for r in ids] for a in ("member_age_band", "member_gender", "hospital_city")},
                        feats, reasons)  # fmt: skip
    tr, va = train.split(frame, float(c["training"]["validation_fraction"]))
    text = train.fit(frame, tr, c)
    sha = train.sha256_text(text)
    scores = train.predict(text, frame.x[va])
    metrics = train.evaluate(scores, frame.y[va], {a: [v[i] for i in va] for a, v in frame.attrs.items()}, c)
    passed, why = train.gate(metrics, c)
    reference = train.reference_distribution(frame, tr, train.predict(text, frame.x[tr]))
    card = train.model_card(name=str(c["governed_name"]), sha256=sha, frame=frame, train_idx=tr, val_idx=va,
                            metrics=metrics, passed=passed, reasons=why, dataset=Path("offline-store"), cfg=c,
                            note=note)  # fmt: skip
    return Candidate(str(c["governed_name"]), text, sha, metrics, passed, why, card, reference, c["params"])
