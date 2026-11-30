#!/usr/bin/env python3
"""Generate the Grafana dashboards (Phase 10) from a compact spec: infra/local/grafana/dashboards/*.json.

    tools/gen_dashboards.py

The same JSON is provisioned at Tier A (process-compose Grafana) and Tier B (Grafana ConfigMap). Panels read
Prometheus; the trace panel reads Tempo. Colors are left to Grafana's palette except the SLO thresholds.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "infra" / "local" / "grafana" / "dashboards"
PROM = {"type": "prometheus", "uid": "prometheus"}

LATENCY = 'sum by (le) (rate(pulse_decision_latency_seconds_bucket{decision_version="0"}[5m]))'
# (title, unit, [(legend, expr)], width)
DECISION_PATH: list[tuple[str, str, list[tuple[str, str]], int]] = [
    ("Decisions per second by outcome", "reqps",
     [("{{outcome}}", 'sum by (outcome) (rate(pulse_decisions_total{decision_version="0"}[1m]))')], 12),
    ("Automated decision latency (request ingest to decision)", "s",
     [("p50", f"histogram_quantile(0.5, {LATENCY})"), ("p99", f"histogram_quantile(0.99, {LATENCY})")], 12),
    ("SLO error ratio over 1 h (budget: latency 1 %, availability 0.1 %, SLA 0.5 %)", "percentunit",
     [("{{slo}}", "slo:error_ratio:rate1h")], 12),
    ("Final decisions by maker", "reqps",
     [("{{decided_by}}", "sum by (decided_by) (rate(pulse_final_decisions_total[5m]))")], 12),
    ("Consumer lag (seconds of records behind)", "s",
     [("{{group}} / {{topic}}", "max by (group, topic) (pulse_consumer_lag_seconds)")], 12),
    ("Flink back-pressure (ms per second)", "ms",
     [("{{task_name}}", "max by (task_name) (flink_taskmanager_job_task_backPressuredTimeMsPerSecond)")], 12),
    ("Oldest undelivered hospital notification", "s", [("oldest", "max(pulse_outbox_oldest_pending_seconds)")], 8),
    ("Late visibility exceptions (15 min)", "short",
     [("late", "sum(increase(flink_taskmanager_job_task_operator_lateVisibilityExceptions[15m]))")], 8),
    ("Decision batch duration p99", "s",
     [("p99", "histogram_quantile(0.99, sum by (le) (rate(pulse_decision_batch_seconds_bucket[5m])))")], 8),
]  # fmt: skip


def _panel(
    i: int, title: str, unit: str, targets: list[tuple[str, str]], *, width: int, x: int, y: int
) -> dict[str, Any]:
    return {
        "id": i + 1,
        "type": "timeseries",
        "title": title,
        "datasource": PROM,
        "gridPos": {"h": 8, "w": width, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 2, "fillOpacity": 0}}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
        "targets": [
            {"refId": chr(65 + k), "datasource": PROM, "expr": e, "legendFormat": leg}
            for k, (leg, e) in enumerate(targets)
        ],
    }


def dashboard(uid: str, title: str, spec: list[tuple[str, str, list[tuple[str, str]], int]]) -> dict[str, Any]:
    panels, x, y, row_h = [], 0, 0, 8
    for i, (t, unit, targets, width) in enumerate(spec):
        if x + width > 24:
            x, y = 0, y + row_h
        panels.append(_panel(i, t, unit, targets, width=width, x=x, y=y))
        x += width
    return {
        "uid": uid, "title": title, "tags": ["pulse"], "timezone": "browser", "schemaVersion": 39, "version": 1,
        "refresh": "10s", "time": {"from": "now-1h", "to": "now"}, "panels": panels,
        "description": "Runbooks for every alert: docs/runbooks/ in the repository.",
    }  # fmt: skip


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    d = dashboard("pulse-decision-path", "PULSE: decision path, SLOs and lag", DECISION_PATH)
    (OUT / "decision-path.json").write_text(json.dumps(d, indent=2) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}/decision-path.json ({len(d['panels'])} panels)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
