"""Label policy (ADR 0026), fairness metric, approval gate and drift (PSI): the rules, checked in isolation."""

from __future__ import annotations

import numpy as np
import pytest

from pulse.ml import bootstrap, drift, train
from pulse.ml.labels import DAY_MS, label_at

T = 200 * DAY_MS
MATURE = 90 * DAY_MS


@pytest.mark.parametrize(
    ("verdict", "available", "event", "expected"),
    [
        ("FRAUD_CONFIRMED", T - DAY_MS, T - 100 * DAY_MS, (1, "fraud_confirmed")),
        ("FRAUD_CONFIRMED", T + DAY_MS, T - 100 * DAY_MS, (0, "assumed_clean_mature")),  # not known yet at T
        ("FRAUD_CONFIRMED", T - DAY_MS, T - 30 * DAY_MS, (None, "immature")),  # early verdict, immature request
        ("NOT_FRAUD", T - DAY_MS, T - 100 * DAY_MS, (0, "investigated_clean")),
        ("INCONCLUSIVE", T - DAY_MS, T - 100 * DAY_MS, (None, "inconclusive")),
        (None, None, T - 100 * DAY_MS, (0, "assumed_clean_mature")),
        (None, None, T - 10 * DAY_MS, (None, "immature")),
    ],
)
def test_label_policy_never_uses_the_future(verdict: str | None, available: int | None, event: int,
                                            expected: tuple[int | None, str]) -> None:  # fmt: skip
    lab = label_at(verdict, available, event, T, MATURE)
    assert (lab.value, lab.reason) == expected


def test_fairness_gap_and_gate() -> None:
    cfg = bootstrap.model_config()
    rng = np.random.default_rng(1)
    n = 4000
    y = (rng.random(n) < 0.05).astype(int)
    group = np.where(rng.random(n) < 0.5, "F", "M")
    scores = np.clip(np.where(y == 1, 0.8, 0.1) + rng.normal(0, 0.05, n), 0.0, 1.0)
    fair = train.fairness(scores, y, {"member_gender": group.tolist()}, 0.5, 200)
    assert fair["member_gender"]["fpr_gap"] < 0.01
    unfair_scores = np.clip(scores + np.where((group == "F") & (y == 0), 0.45, 0.0), 0.0, 1.0)  # flags clean women
    bad = train.fairness(unfair_scores, y, {"member_gender": group.tolist()}, 0.5, 200)
    assert bad["member_gender"]["fpr_gap"] > 0.3
    metrics = train.evaluate(unfair_scores, y, {"member_gender": group.tolist(), "member_age_band": ["x"] * n,
                                                "hospital_city": ["c"] * n}, cfg)  # fmt: skip
    passed, reasons = train.gate(metrics, cfg)
    assert not passed
    assert any(r.startswith("fpr_gap[member_gender]") for r in reasons)
    assert set(metrics["fairness_points"]) == {"pend_threshold", "review_capacity"}
    assert metrics["lift_at_capacity"] > 1


def test_psi() -> None:
    edges = [1.0, 2.0, 3.0]
    base = [0.25, 0.25, 0.25, 0.25]
    same, _ = drift.shares([0.5, 1.5, 2.5, 3.5] * 100, edges)
    assert drift.psi(base, same) == pytest.approx(0.0, abs=1e-9)
    shifted, _ = drift.shares([3.5] * 300 + [0.5] * 100, edges)
    assert drift.psi(base, shifted) > 0.25 and drift.status(drift.psi(base, shifted)) == "significant"
