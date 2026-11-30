"""Governed training: label-delay-aware data, deterministic LightGBM, evaluation, fairness, model card.

The training set is the offline point-in-time feature vectors of a generated dataset (the same reference
the online vectors are proven equal to) with labels as known at the cut-off (``labels.py``, ADR 0026).
Fairness attributes (age band, gender, city) are never model inputs; they are joined only for the gate.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve, roc_auc_score, roc_curve

from pulse.features import definitions
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.ml import bootstrap
from pulse.ml.labels import DAY_MS, labels_for
from pulse.replay.reference import temporal_reference

ROOT = Path(__file__).resolve().parents[3]


@dataclass
class Frame:
    ids: list[str]
    x: np.ndarray
    y: np.ndarray
    times: np.ndarray
    attrs: dict[str, list[str]]
    features: list[str]
    label_reasons: dict[str, int] = field(default_factory=dict)


def training_dataset(cfg: dict[str, Any]) -> Path:
    """Generate (once, cached under .data/training) the governed training dataset."""
    t = cfg["training"]
    p = load_profile(t["profile"])
    p = p.model_copy(update={"stay_events_per_day": float(t["stay_events_per_day"])})
    seed = p.seed_default + int(t["seed_offset"])
    out = ROOT / ".data" / "training" / f"{p.name}-{t['days']}d-{seed}-governed"
    if not (out / "manifest.json").exists():
        window = Window(0, int(t["days"]), warm_days=int(t["warm_days"]))
        generate_files(Engine(World(p, seed, bootstrap.ANCHOR_MS), window), out)
    return out


def build_frame(dataset: Path, cfg: dict[str, Any], features: list[str] | None = None) -> Frame:
    fs = definitions.load()
    feats = list(features or cfg["features"])
    ids, vectors, _truth_labels, times = bootstrap.offline_vectors(dataset, fs)
    manifest = json.loads((dataset / "manifest.json").read_text())
    cutoff = int(manifest["end_ms"])  # training happens at the end of the data: what was known then
    maturity = int(cfg["training"]["maturity_days"]) * DAY_MS
    labels = labels_for(dataset, cutoff, maturity)
    joined = temporal_reference(dataset)
    rows = pq.read_table(dataset / "preauth.requested.parquet", columns=["request_id", "hospital_city"]).to_pylist()
    city = {r["request_id"]: r["hospital_city"] for r in rows}
    keep = [i for i, rid in enumerate(ids) if labels[rid].value is not None]
    reasons: dict[str, int] = {}
    for rid in ids:
        reasons[labels[rid].reason] = reasons.get(labels[rid].reason, 0) + 1
    x = np.array([[np.nan if vectors[i].get(f) is None else float(vectors[i][f]) for f in feats] for i in keep],
                 dtype=np.float64)  # fmt: skip
    y = np.array([labels[ids[i]].value for i in keep], dtype=np.int32)
    attrs = {
        "member_age_band": [str(joined[ids[i]].get("member_age_band")) for i in keep],
        "member_gender": [str(joined[ids[i]].get("member_gender")) for i in keep],
        "hospital_city": [str(city.get(ids[i])) for i in keep],
    }
    return Frame([ids[i] for i in keep], x, y, np.array([times[i] for i in keep]), attrs, feats, reasons)


def split(frame: Frame, validation_fraction: float) -> tuple[np.ndarray, np.ndarray]:
    """Out-of-time split: the latest ``validation_fraction`` of the mature requests validate."""
    order = np.argsort(frame.times, kind="stable")
    cut = int(len(order) * (1 - validation_fraction))
    return order[:cut], order[cut:]


def fit(frame: Frame, idx: np.ndarray, cfg: dict[str, Any]) -> str:
    params = dict(cfg["params"]) | {"num_threads": 1, "deterministic": True, "force_row_wise": True, "verbose": -1}
    ds = lgb.Dataset(frame.x[idx], frame.y[idx], feature_name=frame.features, free_raw_data=False)
    return str(lgb.train(params, ds, num_boost_round=int(cfg["rounds"])).model_to_string())


def predict(model_text: str, x: np.ndarray) -> np.ndarray:
    return np.asarray(lgb.Booster(model_str=model_text).predict(x, num_threads=1), dtype=np.float64)


def evaluate(scores: np.ndarray, y: np.ndarray, attrs: dict[str, list[str]], cfg: dict[str, Any]) -> dict[str, Any]:
    ev, fair = cfg["evaluation"], cfg["gate"]["fairness"]
    k = max(int(len(y) * float(ev["review_capacity_fraction"])), 1)
    top = np.argsort(-scores, kind="stable")[:k]
    bins = int(ev["calibration_bins"])
    order = np.argsort(scores, kind="stable")
    calib = [{"mean_score": float(scores[c].mean()), "fraud_rate": float(y[c].mean()), "n": len(c)}
             for c in np.array_split(order, bins) if len(c)]  # fmt: skip
    ece = sum(c["n"] * abs(c["mean_score"] - c["fraud_rate"]) for c in calib) / max(len(y), 1)
    out: dict[str, Any] = {
        "n": len(y), "fraud_rate": float(y.mean()),
        "roc_auc": float(roc_auc_score(y, scores)), "pr_auc": float(average_precision_score(y, scores)),
        "review_capacity": k, "precision_at_capacity": float(y[top].mean()),
        "recall_at_capacity": float(y[top].sum() / max(y.sum(), 1)),
        "brier": float(brier_score_loss(y, scores)), "ece": float(ece), "calibration": calib,
        "pend_rate_at_threshold": float((scores >= float(fair["threshold"])).mean()),
    }  # fmt: skip
    out["lift_at_capacity"] = out["precision_at_capacity"] / max(out["fraud_rate"], 1e-12)
    cut = float(scores[top[-1]])  # the review queue's operating point: the k-th highest score
    points = {"pend_threshold": float(fair["threshold"]), "review_capacity": cut}
    out["fairness_points"] = {p: fairness(scores, y, attrs, points[p], int(fair["min_negatives"]))
                              for p in fair["operating_points"]}  # fmt: skip
    out["fairness"] = out["fairness_points"][fair["operating_points"][0]]
    out["curves"] = curves(scores, y)
    return out


def fairness(scores: np.ndarray, y: np.ndarray, attrs: dict[str, list[str]], threshold: float,
             min_negatives: int) -> dict[str, Any]:  # fmt: skip
    """False-positive rate at the PEND threshold among true negatives, per value of each attribute."""
    out: dict[str, Any] = {}
    flagged = scores >= threshold
    for attr, values in attrs.items():
        v = np.array(values)
        per: dict[str, Any] = {}
        for val in sorted(set(values)):
            neg = (v == val) & (y == 0)
            n = int(neg.sum())
            per[val] = {"negatives": n, "fpr": float(flagged[neg].mean()) if n else None, "gated": n >= min_negatives}
        gated = [p["fpr"] for p in per.values() if p["gated"] and p["fpr"] is not None]
        out[attr] = {"values": per, "fpr_gap": float(max(gated) - min(gated)) if len(gated) >= 2 else 0.0}
    return out


def curves(scores: np.ndarray, y: np.ndarray, points: int = 50) -> dict[str, list[list[float]]]:
    """ROC and precision-recall points (for the charts)."""
    fpr, tpr, _ = roc_curve(y, scores)
    prec, rec, _ = precision_recall_curve(y, scores)
    pick = np.linspace(0, len(fpr) - 1, min(points, len(fpr))).astype(int)
    pick_pr = np.linspace(0, len(prec) - 1, min(points, len(prec))).astype(int)
    return {"roc": [[float(fpr[i]), float(tpr[i])] for i in pick],
            "pr": [[float(rec[i]), float(prec[i])] for i in pick_pr]}  # fmt: skip


def gate(metrics: dict[str, Any], cfg: dict[str, Any]) -> tuple[bool, list[str]]:
    """Every check of the approval gate; the reasons list names each failure."""
    g = cfg["gate"]
    reasons = []
    if metrics["roc_auc"] < float(g["min_roc_auc"]):
        reasons.append(f"roc_auc {metrics['roc_auc']:.3f} < {g['min_roc_auc']}")
    if metrics["pr_auc"] < float(g["min_pr_auc"]):
        reasons.append(f"pr_auc {metrics['pr_auc']:.3f} < {g['min_pr_auc']}")
    if metrics["lift_at_capacity"] < float(g["min_lift_at_capacity"]):
        lift, lim = metrics["lift_at_capacity"], g["min_lift_at_capacity"]
        reasons.append(f"lift_at_capacity {lift:.2f} < {lim}")
    if metrics["brier"] > float(g["max_brier"]):
        reasons.append(f"brier {metrics['brier']:.4f} > {g['max_brier']}")
    for point, per_attr in metrics["fairness_points"].items():
        for attr, f in per_attr.items():
            if f["fpr_gap"] > float(g["fairness"]["max_fpr_gap"]):
                reasons.append(f"fpr_gap[{attr}] {f['fpr_gap']:.3f} > {g['fairness']['max_fpr_gap']} at {point}")
    return not reasons, reasons


def reference_distribution(frame: Frame, idx: np.ndarray, scores: np.ndarray, bins: int = 10) -> dict[str, Any]:
    """Quantile bin edges per feature (and the score) on the training data: the drift baseline (PSI)."""
    ref: dict[str, Any] = {"features": {}, "score": None}
    for j, f in enumerate(frame.features):
        col = frame.x[idx, j]
        ref["features"][f] = _bins(col, bins)
    ref["score"] = _bins(scores, bins)
    return ref


def _bins(col: np.ndarray, bins: int) -> dict[str, Any]:
    vals = col[~np.isnan(col)]
    edges = sorted(set(np.quantile(vals, np.linspace(0, 1, bins + 1)[1:-1]).tolist())) if len(vals) else []
    counts = np.histogram(vals, bins=[-np.inf, *edges, np.inf])[0] if len(vals) else np.array([])
    return {"edges": edges, "shares": (counts / max(counts.sum(), 1)).tolist(),
            "missing_share": float(np.isnan(col).mean()) if len(col) else 0.0}  # fmt: skip


def model_card(*, name: str, sha256: str, frame: Frame, train_idx: np.ndarray, val_idx: np.ndarray,
               metrics: dict[str, Any], passed: bool, reasons: list[str], dataset: Path,
               cfg: dict[str, Any], note: str = "") -> dict[str, Any]:  # fmt: skip
    return {
        "model": name, "sha256": sha256, "intended_use": "rank synthetic pre-auth requests for human review; "
        "never rejects on its own (ADR 0028)", "not_for": "real claims; any decision without the hard rules",
        "training_data": {"dataset": dataset.name, "rows_train": len(train_idx), "rows_validation": len(val_idx),
                          "label_policy": "ADR 0026: verdicts known at the cut-off; mature requests only",
                          "label_reasons": frame.label_reasons},
        "features": frame.features, "excluded_attributes": ["member_age_band", "member_gender", "hospital_city"],
        "params": cfg["params"], "rounds": cfg["rounds"], "evaluation": {k: v for k, v in metrics.items()
                                                                          if k not in ("curves", "calibration")},
        "gate": {"passed": passed, "reasons": reasons, "thresholds": cfg["gate"]}, "note": note,
        "limitations": ["synthetic data and planted fraud patterns", "uninvestigated frauds are labelled clean",
                        "trained on offline vectors from simulated ingest order"],
    }  # fmt: skip


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()
