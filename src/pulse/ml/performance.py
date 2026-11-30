"""Delayed-label performance tracking: how good the live model looks as labels trickle in (Phase 6).

Fraud verdicts arrive 30-90 days after the decision, so a model's live precision is unknown on the day it
decides. For a list of "as of" times, this joins the logged scores with the verdicts known by then and
reports label coverage and the metrics on the labelled part. The same label policy as training applies
(ADR 0026): positives are confirmed frauds known by then; negatives are verdicts of no fraud, or mature
decisions without a verdict.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import numpy as np
from sklearn.metrics import average_precision_score, roc_auc_score

from pulse.ml.labels import label_at


def track(
    decisions: list[Mapping[str, Any]],
    admissions: Mapping[str, Mapping[str, Any]],
    request_admission: Mapping[str, str],
    as_of: list[int],
    maturity_ms: int,
) -> list[dict[str, Any]]:
    """``decisions``: logged decisions with fraud_score; ``admissions``: ground truth by admission id."""
    scored = [d for d in decisions if d.get("fraud_score") is not None]
    out = []
    for t in as_of:
        ys, ss = [], []
        for d in scored:
            a = admissions.get(request_admission.get(str(d["request_id"]), ""))
            if a is None:
                continue
            lab = label_at(a.get("verdict"), a.get("label_available_at"), int(d["request_event_time"]), t, maturity_ms)
            if lab.value is not None:
                ys.append(lab.value)
                ss.append(float(d["fraud_score"]))
        y, s = np.array(ys), np.array(ss)
        both = len(y) > 0 and 0 < y.sum() < len(y)
        out.append({
            "as_of": t, "scored": len(scored), "labelled": len(y), "coverage": len(y) / max(len(scored), 1),
            "positives": int(y.sum()) if len(y) else 0,
            "roc_auc": float(roc_auc_score(y, s)) if both else None,
            "pr_auc": float(average_precision_score(y, s)) if both else None,
        })  # fmt: skip
    return out
