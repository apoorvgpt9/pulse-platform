#!/usr/bin/env python3
"""Build every chart in docs/_generated/charts/ from captured run outputs (PLAN.md rule 6).

tools/charts.py            # all charts whose inputs exist
tools/charts.py generator  # one chart
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from pathlib import Path

from pulse.observability import charts as c

GEN = Path(__file__).resolve().parent.parent / "docs" / "_generated"


def generator() -> Path | None:
    rep = GEN / "generator" / "kafka-dev-10x-peak.json"
    rates = GEN / "generator" / "rates-dev.json"
    if not rep.exists() or not rates.exists():
        return None
    r = json.loads(rep.read_text())
    target = json.loads(rates.read_text())
    tl = r["timeline_per_second"][:-1]  # the last second is partial
    xs = list(range(len(tl)))
    goal = target["preauth_per_s"]["10x_peak"] + target["stay_events_per_s"]["10x_peak"]
    mean = sum(tl) / len(tl)
    fig, ax = c.figure(
        f"Generator output at 10x the dev peak: {mean:,.0f} msg/s ({mean / goal:.1%} of nominal)",
        f"messages handed to Kafka per second; {r['minutes']:.0f}-minute live run, dev profile, seed {r['seed']}; "
        f"producer p99 behind schedule {r['behind_schedule_p99_ms']} ms",
    )
    c.line(ax, xs, tl, slot=0, label="sent per second")
    ax.set_ylim(0, max(*tl, goal) * 1.25)
    c.reference(ax, goal, f"nominal 10x peak: {goal:,.0f} msg/s (pre-auth + stay events)")
    c.legend(ax)
    ax.set_xlabel("seconds since start")
    ax.set_ylabel("messages per second")
    return c.save(fig, "generator-10x-dev-peak")


def _ml(name: str) -> dict | None:  # type: ignore[type-arg]
    p = GEN / "ml" / f"{name}.json"
    return json.loads(p.read_text()) if p.exists() else None


def ml_roc() -> Path | None:
    r = _ml("champion")
    if not r:
        return None
    m = r["metrics"]
    fig, ax = c.figure(f"Champion model: ROC AUC {m['roc_auc']:.3f} on out-of-time validation",
                       f"pulse-fraud v{r['version']}; {m['n']:,} mature requests, fraud rate {m['fraud_rate']:.1%} "
                       "(labels as known at the training cut-off, ADR 0026)")  # fmt: skip
    xs, ys = zip(*m["curves"]["roc"], strict=True)
    c.line(ax, list(xs), list(ys), slot=0, label="champion")
    ax.plot([0, 1], [0, 1], color=c.INK_2, linewidth=1, label="chance")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1.02)
    ax.set_xlabel("false-positive rate")
    ax.set_ylabel("true-positive rate")
    c.legend(ax)
    return c.save(fig, "ml-roc")


def ml_pr() -> Path | None:
    r = _ml("champion")
    if not r:
        return None
    m = r["metrics"]
    fig, ax = c.figure(f"Champion model: precision-recall (PR AUC {m['pr_auc']:.3f})",
                       f"at the review queue's capacity ({m['review_capacity']:,} = 8 % of requests): precision "
                       f"{m['precision_at_capacity']:.2f}, recall {m['recall_at_capacity']:.2f}")  # fmt: skip
    xs, ys = zip(*m["curves"]["pr"], strict=True)
    c.line(ax, list(xs), list(ys), slot=0, label="champion")
    c.reference(ax, m["fraud_rate"], f"base rate {m['fraud_rate']:.1%} (a random ranking)")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1.02)
    ax.set_xlabel("recall")
    ax.set_ylabel("precision")
    c.legend(ax, loc="upper right")
    return c.save(fig, "ml-precision-recall")


def ml_calibration() -> Path | None:
    r = _ml("champion")
    if not r:
        return None
    cal = r["metrics"]["calibration"]
    m = r["metrics"]
    fig, ax = c.figure(f"Champion model calibration: Brier {m['brier']:.4f}, ECE {m['ece']:.4f}",
                       "each point: one tenth of the validation requests, by score; "
                       "on the diagonal = calibrated")  # fmt: skip
    xs = [b["mean_score"] for b in cal]
    ys = [b["fraud_rate"] for b in cal]
    ax.plot(xs, ys, "o-", color=c.SERIES[0], linewidth=2, markersize=8, markeredgecolor=c.SURFACE,
            markeredgewidth=2, label="champion (deciles)")  # fmt: skip
    top = max(*xs, *ys) * 1.1
    ax.plot([0, top], [0, top], color=c.INK_2, linewidth=1, label="perfectly calibrated")
    ax.set_xlabel("mean predicted fraud probability")
    ax.set_ylabel("observed fraud rate")
    c.legend(ax, loc="upper left")
    return c.save(fig, "ml-calibration")


def ml_fairness() -> Path | None:
    fair, unfair = _ml("champion"), _ml("planted-unfair")
    if not fair or not unfair:
        return None
    labels, a, b = [], [], []
    fa = fair["metrics"]["fairness_points"]["review_capacity"]
    fb = unfair["metrics"]["fairness_points"]["review_capacity"]
    for attr in ("member_gender", "member_age_band", "hospital_city"):
        for val, v in fa[attr]["values"].items():
            if not v["gated"]:
                continue
            labels.append(f"{attr.split('_', 1)[1].replace('_', ' ')}: {val}")
            a.append(100 * (v["fpr"] or 0.0))
            b.append(100 * (fb[attr]["values"].get(val, {}).get("fpr") or 0.0))
    gap = 100 * fb["member_gender"]["fpr_gap"]
    fig, ax = c.figure("False-positive rate at the review queue's capacity (top 8 %), by group",
                       f"the gate allows a gap of 5 points within an attribute; the planted unfair model's gender "
                       f"gap is {gap:.1f} points: blocked", height=5.2)  # fmt: skip
    c.hbars(ax, labels, [("champion (gate passed)", a), ("planted unfair model (gate failed)", b)])
    ax.set_xlabel("false-positive rate among true negatives (%)")
    c.legend(ax, loc="lower right")
    return c.save(fig, "ml-fairness-fpr")


def ml_delayed_labels() -> Path | None:
    r = _ml("shadow-drift-delayed-labels")
    if not r:
        return None
    t = r["delayed_labels"]
    days = [round((x["as_of"] - t[0]["as_of"]) / 86_400_000) for x in t]
    cov = [100 * x["coverage"] for x in t]
    fig, ax = c.figure("Live performance becomes knowable only as labels arrive",
                       f"{t[0]['scored']:,} decisions of one simulated day; share with a usable label (ADR 0026) "
                       "as of each later date")  # fmt: skip
    c.line(ax, days, cov, slot=0, label="labelled decisions (%)")
    ax.set_ylim(0, 105)
    ax.set_xlabel("days after the decisions")
    ax.set_ylabel("decisions with a label (%)")
    return c.save(fig, "ml-delayed-label-coverage")


def ml_drift() -> Path | None:
    r = _ml("shadow-drift-delayed-labels")
    if not r:
        return None
    feats = sorted(r["drift"]["features"].items(), key=lambda kv: -kv[1]["psi"])
    labels = [f for f, _ in feats]
    vals = [v["psi"] for _, v in feats]
    fig, ax = c.figure("Feature drift: live day vs the champion's training data (PSI)",
                       "a Tier A run has 1-2 days of history: history counts sit far below training levels, "
                       "as PSI flags", height=6.0)  # fmt: skip
    c.hbars(ax, labels, [("PSI", vals)])
    c.vreference(ax, 0.1, "0.1: moderate shift", style="--")
    c.vreference(ax, 0.25, "0.25: significant shift")
    ax.set_xlabel("population stability index")
    c.legend(ax, loc="lower right")
    return c.save(fig, "ml-feature-drift")


CHARTS: dict[str, Callable[[], Path | None]] = {
    "generator": generator, "ml-roc": ml_roc, "ml-pr": ml_pr, "ml-calibration": ml_calibration,
    "ml-fairness": ml_fairness, "ml-delayed-labels": ml_delayed_labels, "ml-drift": ml_drift,
}  # fmt: skip


def main() -> None:
    names = sys.argv[1:] or list(CHARTS)
    for n in names:
        out = CHARTS[n]()
        print(f"{n}: {out if out else 'inputs missing, skipped'}")


if __name__ == "__main__":
    main()
