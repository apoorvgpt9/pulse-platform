"""Charts over the ClickHouse analytics (Phase 9): decision-path latency, who decides, hospital scorecards.

Drawn with the shared PULSE chart style (``pulse.observability.charts``); every chart's numbers are also in
``docs/_generated/b7/analytics.json`` next to it.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pulse.analytics.store import ClickHouse
from pulse.observability import charts as style


def _latency(ch: ClickHouse) -> dict[str, Any]:
    rows = ch.rows(
        "SELECT dateDiff('millisecond', request_ingest_time, decided_at) AS ms FROM pulse.decisions FINAL"
        " WHERE decision_version = 0"
    )
    ms = sorted(int(r["ms"]) for r in rows)
    q = {p: ms[min(len(ms) - 1, int(p / 100 * len(ms)))] for p in (50, 95, 99)} if ms else {}
    sub = f"{len(ms):,} requests, Tier A (4 cores); p50 {q.get(50)} ms, p99 {q.get(99)} ms"
    fig, ax = style.figure("Automated decision path: request ingested to decision made", sub)
    cap = ms[min(len(ms) - 1, int(0.995 * len(ms)))] if ms else 1
    ax.hist([m for m in ms if m <= cap], bins=40, color=style.SERIES[0], edgecolor=style.SURFACE, linewidth=2)
    style.vreference(ax, q.get(50, 0), f"p50 {q.get(50)} ms", "--")
    style.vreference(ax, q.get(99, 0), f"p99 {q.get(99)} ms", "-")
    ax.set_xlabel("milliseconds (requests above the 99.5th percentile not drawn)")
    ax.set_ylabel("requests")
    style.legend(ax, "upper right")
    style.save(fig, "analytics-decision-path-latency")
    return {"count": len(ms), "p50_ms": q.get(50), "p95_ms": q.get(95), "p99_ms": q.get(99)}


def _who_decides(ch: ClickHouse) -> dict[str, Any]:
    rows = ch.rows(
        """WITH r AS (SELECT request_id, any(request_type) AS t, anyIf(decided_by, is_final) AS by,
                             countIf(is_final) AS finals
                      FROM pulse.decisions FINAL GROUP BY request_id)
           SELECT t, countIf(finals > 0 AND by IN ('RULES', 'RULES_AND_MODEL')) AS automated,
                  countIf(by = 'REVIEWER') AS reviewer, countIf(by = 'SLA_TIMER') AS sla_timer,
                  countIf(finals = 0) AS undecided, count() AS n
           FROM r GROUP BY t ORDER BY t"""
    )
    labels = [str(r["t"]) for r in rows]
    share = {k: [100.0 * int(r[k]) / max(int(r["n"]), 1) for r in rows]
             for k in ("automated", "reviewer", "sla_timer", "undecided")}  # fmt: skip
    fig, ax = style.figure(
        "Who made the final decision, by request type",
        "share of requests; Tier A run with compressed SLA timers (act 40 s after the request)",
        height=4.6,
    )
    style.stacked_hbars(ax, labels, [
        ("automated (rules + model)", share["automated"]), ("reviewer", share["reviewer"]),
        ("SLA timer (auto-approved)", share["sla_timer"]),
        ("not final yet (supervisor, or discharge before its SLA)", share["undecided"]),
    ])  # fmt: skip
    ax.set_xlim(0, 100)
    ax.set_xlabel("% of requests")
    style.legend_below(ax, ncol=2)
    style.save(fig, "analytics-who-decides")
    return {"by_type": rows}


def _scorecards(ch: ClickHouse) -> dict[str, Any]:
    rows = ch.rows(
        """SELECT hospital_id, countIf(decision_version = 0) AS n,
                  countIf(decision_version = 0 AND outcome = 'APPROVE') / n AS approve,
                  countIf(decision_version = 0 AND has(reason_codes, 'ML_HIGH_RISK')) / n AS flagged
           FROM pulse.decisions FINAL GROUP BY hospital_id ORDER BY n DESC, hospital_id LIMIT 12"""
    )
    labels = [f"{r['hospital_id']} ({int(r['n'])})" for r in rows]
    fig, ax = style.figure(
        "Hospital scorecard: the 12 busiest hospitals",
        "share of their requests auto-approved, and flagged high-risk by the model",
    )
    style.hbars(ax, labels, [("auto-approved", [100.0 * float(r["approve"]) for r in rows]),
                             ("flagged high-risk", [100.0 * float(r["flagged"]) for r in rows])])  # fmt: skip
    ax.set_xlabel("% of the hospital's requests (request count in brackets)")
    style.legend_below(ax, ncol=2)
    style.save(fig, "analytics-hospital-scorecard")
    return {"hospitals": rows}


def draw(ch: ClickHouse, out_dir: Path) -> dict[str, Any]:
    summary = {"latency": _latency(ch), "who_decides": _who_decides(ch), "scorecards": _scorecards(ch)}
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "charts.json").write_text(json.dumps(summary, indent=2, sort_keys=True, default=str) + "\n")
    return summary
