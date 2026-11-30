"""Autoscaling the decision service on lag with KEDA (PLAN.md Phase 13: "KEDA behaviour charted"), at Tier B.

KEDA's ScaledObject (infra/gitops/platform/services/services.yaml) scales the decision-service StatefulSet between
2 and 4 replicas on the `decision-service` group's lag on `preauth.enriched` (target 200 records per replica).
To see it act, the test builds a backlog deterministically: autoscaling is paused at 0 replicas
(`autoscaling.keda.sh/paused-replicas`), a large generated day flows through the Flink jobs into
`preauth.enriched`, and autoscaling is resumed. Sampled every 2 s from then on: ready replicas, the HPA's desired
replicas, and the group's lag, through the scale-out and the scale-in (the HPA's default 5 min stabilisation).
Afterwards every request of the day must have exactly one decision, as in B2.

Evidence: docs/_generated/kind/keda-autoscaling.json and the chart autoscaling-keda.png.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest

from tests.kind.test_b2_chaos import kubectl
from tests.kind.test_e2e_smoke import load_host_env

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "_generated" / "kind"
PAUSE = "autoscaling.keda.sh/paused-replicas"
pytestmark = [pytest.mark.kind, pytest.mark.slow, pytest.mark.timeout(2400)]


def _replicas() -> tuple[int, int]:
    sts = json.loads(kubectl("-n", "pulse", "get", "statefulset", "decision-service", "-o", "json"))
    ready = int(sts["status"].get("readyReplicas") or 0)
    try:
        hpa = json.loads(kubectl("-n", "pulse", "get", "hpa", "keda-hpa-decision-service", "-o", "json"))
        desired = int(hpa["status"].get("desiredReplicas") or 0)
    except RuntimeError:  # no HPA while KEDA is paused
        desired = int(sts["spec"].get("replicas") or 0)
    return ready, desired


def _lag(consumer: Any, topic: str = "preauth.enriched") -> int:
    from confluent_kafka import TopicPartition

    parts = sorted(consumer.list_topics(topic, timeout=10).topics[topic].partitions)
    committed = consumer.committed([TopicPartition(topic, p) for p in parts], timeout=10)
    total = 0
    for tp in committed:
        _lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=10)
        total += max(hi - max(tp.offset, 0), 0)
    return total


def test_keda_scales_the_decision_service_on_lag(tmp_path: Path) -> None:
    load_host_env()
    import pyarrow.parquet as pq
    from confluent_kafka import Consumer

    from pulse.common.avro import AvroSerde, RegistryClient, load_schema
    from pulse.common.config import profile
    from pulse.common.kafka import client_base
    from pulse.generator.engine import Engine, Window
    from pulse.generator.profile import load_profile
    from pulse.generator.sinks import generate_files
    from pulse.generator.world import World
    from pulse.replay import files, harness
    from tests.conftest import ANCHOR_MS

    cfg = profile()
    p = load_profile("fast").model_copy(update={"preauths_per_day": 12_000, "stay_events_per_day": 4_000.0})
    seed = p.seed_default + 77 + int(time.time()) % 1_000_000
    data = tmp_path / "keda"
    generate_files(Engine(World(p, seed, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    truth = {str(r["request_id"]) for r in pq.read_table(data / "ground_truth_requests.parquet").to_pylist()}
    files.load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    time.sleep(30)
    probe = Consumer({**client_base(), "group.id": "decision-service", "enable.auto.commit": False})
    samples: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    t0 = time.time()

    def sample(phase: str) -> dict[str, Any]:
        ready, desired = _replicas()
        try:
            lag: int | None = _lag(probe)
        except Exception:  # a broker unreachable for a moment: record a gap, keep sampling
            lag = None
        row = {"t": round(time.time() - t0, 1), "phase": phase, "ready": ready, "desired": desired, "lag": lag}
        samples.append(row)
        return row

    try:
        kubectl("-n", "pulse", "annotate", "scaledobject", "decision-service", f"{PAUSE}=0", "--overwrite")
        events.append({"t": round(time.time() - t0, 1), "event": "autoscaling paused at 0 replicas"})
        while sample("paused")["ready"] > 0:
            time.sleep(2)
        stats = files.replay(data, speed=2400.0, streams=("preauth.requested", "provider.status", "stay.events"))
        events.append({"t": round(time.time() - t0, 1), "event": f"backlog replayed ({stats['sent']})"})
        stable, last = 0, -1
        while stable < 10:  # the Flink jobs have enriched everything: lag unchanged for 20 s
            lag = sample("backlog")["lag"]
            stable = stable + 1 if lag == last else 0
            last = lag
            time.sleep(2)
        kubectl("-n", "pulse", "annotate", "scaledobject", "decision-service", f"{PAUSE}-")
        events.append({"t": round(time.time() - t0, 1), "event": "autoscaling resumed"})
        resumed = time.time()
        while time.time() - resumed < 60 and sample("resumed")["ready"] == 0:
            time.sleep(2)
        if samples[-1]["ready"] == 0:  # KEDA left the StatefulSet at 0: restore the floor by hand (recorded)
            kubectl("-n", "pulse", "scale", "statefulset", "decision-service", "--replicas=2")
            events.append({"t": round(time.time() - t0, 1), "event": "replicas restored to 2 by hand"})
        drained_at: float | None = None
        deadline = time.time() + 900
        while time.time() < deadline:
            row = sample("scaling")
            if row["lag"] == 0 and drained_at is None:  # None (a sampling gap) is not "drained"
                drained_at = time.time()
                events.append({"t": row["t"], "event": "backlog drained"})
            if drained_at is not None and row["ready"] <= 2 and time.time() - drained_at > 30:
                events.append({"t": row["t"], "event": "scaled in to the minimum"})
                break
            time.sleep(2)
    finally:
        subprocess.run([str(ROOT / ".tools" / "kubectl" / "kubectl"), "-n", "pulse", "annotate", "scaledobject",
                        "decision-service", f"{PAUSE}-"], capture_output=True, check=False,
                       env={**os.environ, "KUBECONFIG": str(ROOT / ".data" / "kubeconfig")})  # fmt: skip
        probe.close()

    serde = AvroSerde(RegistryClient(cfg["registry"]["url"]), "decisions", load_schema("decisions"))
    decisions = [d for d in harness.read_all("decisions", serde.deserialize)
                 if d["decision_version"] == 0 and str(d["request_id"]) in truth]  # fmt: skip
    per_request: dict[str, int] = {}
    for d in decisions:
        per_request[str(d["request_id"])] = per_request.get(str(d["request_id"]), 0) + 1
    with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
        in_db = {str(r[0]) for r in c.execute("SELECT request_id FROM decisions WHERE decision_version = 0")}
    peak_ready = max((s["ready"] for s in samples), default=0)
    report = {
        "seed": seed, "requests": len(truth), "replayed": stats["sent"], "events": events,
        "backlog_at_resume": next((s["lag"] for s in samples if s["phase"] == "resumed" and s["lag"] is not None),
                                  None),
        "peak_ready_replicas": peak_ready, "peak_desired_replicas": max((s["desired"] for s in samples), default=0),
        "decisions": {"lost": len(truth - set(per_request)),
                      "duplicated": sum(1 for v in per_request.values() if v > 1),
                      "in_postgres": len(truth & in_db)},
        "samples": samples,
    }  # fmt: skip
    ok = (peak_ready > 2 and report["decisions"]["lost"] == 0 and report["decisions"]["duplicated"] == 0
          and report["decisions"]["in_postgres"] == len(truth))  # fmt: skip
    report["result"] = "PASS" if ok else "FAIL"
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "keda-autoscaling.json").write_text(json.dumps(report, indent=2) + "\n")
    _chart(samples, events)
    assert ok, {k: v for k, v in report.items() if k != "samples"}


def _chart(samples: list[dict[str, Any]], events: list[dict[str, Any]]) -> None:
    from pulse.observability import charts as style

    fig, (lag_ax, rep_ax) = style.figure_rows(
        "KEDA scales the decision service on consumer lag (Tier B)",
        "a backlog built while autoscaling was paused, then released; samples every 2 s", rows=2)  # fmt: skip
    xs = [s["t"] for s in samples]
    ok = [s for s in samples if isinstance(s["lag"], int)]
    style.line(lag_ax, [s["t"] for s in ok], [s["lag"] for s in ok], slot=0, label="decision-service lag (records)")
    lag_ax.set_ylabel("records behind")
    style.line(rep_ax, xs, [s["ready"] for s in samples], slot=1, label="ready replicas")
    style.line(rep_ax, xs, [s["desired"] for s in samples], slot=2, label="HPA desired replicas")
    rep_ax.set_ylabel("replicas")
    rep_ax.set_xlabel("seconds since the experiment started")
    rep_ax.set_yticks(range(0, 6))
    for i, e in enumerate(e for e in events if e["event"].startswith(("autoscaling resumed", "backlog drained"))):
        for ax in (lag_ax, rep_ax):
            style.vreference(ax, e["t"], e["event"] if ax is rep_ax else "_nolegend_", ["--", ":"][i % 2])
    style.legend(lag_ax, loc="upper right")
    style.legend_below(rep_ax, ncol=4)
    style.save(fig, "autoscaling-keda")
