"""Drift monitoring: population stability index (PSI) per feature and for the score (Phase 6).

The baseline is the training distribution stored with every model version (``reference.json``: quantile bin
edges and shares per feature and for the score). Live values come from the logged feature vectors and scores
of decisions. PSI = sum over bins of (live - base) * ln(live / base); below 0.1 stable, 0.1-0.25 moderate,
above 0.25 a significant shift (the usual credit-risk conventions).
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np

EPS = 1e-4


def psi(base_shares: list[float], live_shares: list[float]) -> float:
    total = 0.0
    for base, now in zip(base_shares, live_shares, strict=True):
        b, cur = max(base, EPS), max(now, EPS)
        total += (cur - b) * math.log(cur / b)
    return total


def shares(values: Iterable[float | None], edges: list[float]) -> tuple[list[float], float]:
    vals = list(values)
    present = np.array([v for v in vals if v is not None], dtype=np.float64)
    missing = (len(vals) - len(present)) / max(len(vals), 1)
    counts = np.histogram(present, bins=[-np.inf, *edges, np.inf])[0] if len(present) else np.zeros(len(edges) + 1)
    return (counts / max(counts.sum(), 1)).tolist(), missing


def status(value: float) -> str:
    return "stable" if value < 0.1 else ("moderate" if value < 0.25 else "significant")


def report(
    reference: Mapping[str, Any], vectors: list[Mapping[str, float | None]], scores: list[float]
) -> dict[str, Any]:
    out: dict[str, Any] = {"n": len(vectors), "features": {}, "score": None}
    for f, ref in reference["features"].items():
        live, missing = shares((v.get(f) for v in vectors), ref["edges"])
        p = psi(ref["shares"], live)
        out["features"][f] = {"psi": p, "status": status(p), "missing_share": missing,
                              "missing_share_training": ref["missing_share"]}  # fmt: skip
    if scores:
        live, _ = shares(scores, reference["score"]["edges"])
        p = psi(reference["score"]["shares"], live)
        out["score"] = {"psi": p, "status": status(p)}
    return out
