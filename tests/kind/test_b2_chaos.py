"""B2: exactly once under chaos (PLAN.md §1.1), at Tier B (kind, Chaos Mesh).

During load (a paced replay of a generated day into the cluster's Kafka, through the TLS node-port listener) four
faults are injected with Chaos Mesh: a Kafka broker pod is killed, the Flink TaskManager pod is killed, a
decision-service pod is killed, and one broker gets 2 s of network delay for a minute. Then everything is reconciled
against the generator's ground truth:

- decisions: every request has exactly one automated decision in the topic (read_committed) and in Postgres;
- Iceberg: the lake holds every committed `decisions` record exactly once, with its coordinates;
- notifications: every decision's notification is stored once at the hospital side, however often delivered;
- recovery: consumer lag returns below its threshold after each fault (recovery time per fault).

Evidence: docs/_generated/b2/b2-chaos.json and the chart b2-lag-through-faults.png.
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest

from tests.kind.test_e2e_smoke import load_host_env

ROOT = Path(__file__).resolve().parents[2]
K = str(ROOT / ".tools" / "kubectl" / "kubectl")
GENERATED = ROOT / "docs" / "_generated" / "b2"
SPEED = float(os.environ.get("PULSE_B2_SPEED", "180"))  # one simulated day in 8 minutes
GROUPS = {"flink-temporal": "preauth.requested", "flink-features": "preauth.validated",
          "decision-service": "preauth.enriched", "flink-iceberg": "decisions"}  # fmt: skip
LAG_OK_RECORDS = 50
pytestmark = [pytest.mark.kind, pytest.mark.acceptance, pytest.mark.slow, pytest.mark.timeout(3600)]


def kubectl(*args: str, stdin: str | None = None) -> str:
    env = {**os.environ, "KUBECONFIG": str(ROOT / ".data" / "kubeconfig")}
    r = subprocess.run([K, *args], input=stdin, capture_output=True, text=True, env=env, timeout=120)
    if r.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr[-1000:]}")
    return r.stdout


def chaos(name: str, spec: dict[str, Any], kind: str = "PodChaos") -> None:
    doc = {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": kind,
           "metadata": {"name": name, "namespace": "pulse"}, "spec": spec}  # fmt: skip
    kubectl("apply", "-f", "-", stdin=json.dumps(doc))


def pod_kill(name: str, labels: dict[str, str]) -> dict[str, Any]:
    return {"action": "pod-kill", "mode": "one", "selector": {"namespaces": ["pulse"], "labelSelectors": labels}}


FAULTS: list[tuple[float, str, str, dict[str, Any]]] = [
    (60, "kill-broker", "PodChaos", pod_kill("kill-broker", {   # Strimzi 1.x: StrimziPodSets, not StatefulSets
        "strimzi.io/cluster": "pulse", "strimzi.io/pod-name": "pulse-dual-role-1"})),
    (150, "kill-taskmanager", "PodChaos", pod_kill("kill-taskmanager", {"component": "taskmanager", "app": "pulse"})),
    (240, "kill-decision-service", "PodChaos", pod_kill("kill-decision-service", {
        "app": "decision-service", "statefulset.kubernetes.io/pod-name": "decision-service-1"})),
    (330, "delay-broker", "NetworkChaos", {
        "action": "delay", "mode": "one", "duration": "60s",
        "selector": {"namespaces": ["pulse"], "labelSelectors": {
            "strimzi.io/cluster": "pulse", "strimzi.io/pod-name": "pulse-dual-role-2"}},
        "delay": {"latency": "2000ms", "jitter": "0ms", "correlation": "0"}}),
]  # fmt: skip


class LagSampler(threading.Thread):
    """Samples lag (records) of the decision-path groups every 2 s from the host (harness principal)."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.samples: list[dict[str, Any]] = []
        self.stop = threading.Event()

    def run(self) -> None:
        from confluent_kafka import Consumer as KConsumer
        from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
        from confluent_kafka.admin import AdminClient

        from pulse.common.kafka import client_base

        admin = AdminClient(client_base())
        probe = KConsumer({**client_base(), "group.id": "pulse-harness-b2-lag"})
        t0 = time.monotonic()
        while not self.stop.is_set():
            row: dict[str, Any] = {"t": round(time.monotonic() - t0, 1)}
            for group, topic in GROUPS.items():
                try:
                    res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)], request_timeout=5)
                    committed = {tp.partition: tp.offset for tp in res[group].result().topic_partitions or []
                                 if tp.topic == topic}  # fmt: skip
                    lag = 0
                    for p, off in committed.items():
                        _lo, hi = probe.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
                        lag += max(hi - max(off, 0), 0)
                    row[group] = lag
                except Exception:
                    row[group] = None
            self.samples.append(row)
            time.sleep(2)
        probe.close()


def test_b2_exactly_once_under_chaos(tmp_path: Path) -> None:
    load_host_env()
    import pyarrow.parquet as pq

    from pulse.common.avro import AvroSerde, RegistryClient, load_schema
    from pulse.common.config import profile
    from pulse.generator.engine import Engine, Window
    from pulse.generator.profile import load_profile
    from pulse.generator.sinks import generate_files
    from pulse.generator.world import World
    from pulse.offline import lake
    from pulse.replay import files, harness
    from tests.conftest import ANCHOR_MS

    cfg = profile()
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 20_000.0})
    data = tmp_path / "b2"
    generate_files(Engine(World(p, p.seed_default + 22, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    truth = {str(r["request_id"]) for r in pq.read_table(data / "ground_truth_requests.parquet").to_pylist()}
    with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
        c.execute("TRUNCATE decisions, outbox, hospital_inbox, review_cases, review_actions")
    files.load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    time.sleep(45)  # CDC snapshot streamed and absorbed by the temporal join
    sampler = LagSampler()
    sampler.start()
    fired: list[dict[str, Any]] = []
    t0 = time.monotonic()

    def inject() -> None:
        for at, name, kind, spec in FAULTS:
            while time.monotonic() - t0 < at:
                time.sleep(0.5)
            chaos(name, spec, kind)
            fired.append({"fault": name, "at_s": round(time.monotonic() - t0, 1)})

    injector = threading.Thread(target=inject, daemon=True)
    injector.start()
    stats = files.replay(data, speed=SPEED, streams=("preauth.requested", "provider.status", "stay.events"))
    injector.join(timeout=600)
    # drain: every group back under the threshold for 30 s, or give up after 15 minutes
    deadline = time.monotonic() + 900
    calm_since: float | None = None
    while time.monotonic() < deadline:
        last = sampler.samples[-1] if sampler.samples else {}
        if all(isinstance(last.get(g), int) and last[g] <= LAG_OK_RECORDS for g in GROUPS):
            calm_since = calm_since or time.monotonic()
            if time.monotonic() - calm_since > 30:
                break
        else:
            calm_since = None
        time.sleep(2)
    sampler.stop.set()
    sampler.join(timeout=30)
    for _at, name, kind, _spec in FAULTS:
        kubectl("delete", kind.lower(), name, "-n", "pulse", "--ignore-not-found")

    # reconcile against the ground truth
    reg = RegistryClient(cfg["registry"]["url"])
    topic = [d for d in harness.read_all("decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)
             if d["decision_version"] == 0]  # fmt: skip
    per_request: dict[str, int] = {}
    for d in topic:
        per_request[str(d["request_id"])] = per_request.get(str(d["request_id"]), 0) + 1
    with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
        in_db = {str(r[0]) for r in c.execute("SELECT request_id FROM decisions WHERE decision_version = 0")}
        outbox = int(c.execute("SELECT count(*) FROM outbox").fetchone()[0])  # type: ignore[index]
        stored, deliveries = c.execute("SELECT count(*), coalesce(sum(deliveries), 0) FROM hospital_inbox").fetchone()  # type: ignore[misc]
    coords = lake.coordinates(["decisions"]).get("decisions", [])
    kafka_coords = {(d["_partition"], d["_offset"]) for d in harness.read_all(
        "decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)}  # fmt: skip
    recovery = {}
    for f in fired:
        after = [s for s in sampler.samples if s["t"] >= f["at_s"]]
        peak = max((max(v for k, v in s.items() if k != "t" and isinstance(v, int)) for s in after[:60]), default=0)
        back = next((s["t"] for s in after if all(isinstance(s.get(g), int) and s[g] <= LAG_OK_RECORDS
                                                 for g in GROUPS)), None)  # fmt: skip
        recovery[f["fault"]] = {"peak_lag_records": peak, "recovered_after_s": None if back is None
                                else round(back - f["at_s"], 1)}  # fmt: skip
    duplicated = sum(1 for v in per_request.values() if v > 1)
    report = {
        "requests_ground_truth": len(truth), "replayed": stats["sent"], "faults": fired, "recovery": recovery,
        "decisions": {"lost": len(truth - set(per_request)), "duplicated": duplicated,
                      "in_postgres": len(truth & in_db), "extra": len(set(per_request) - truth)},
        "iceberg": {"kafka_records": len(kafka_coords), "lake_rows": len(coords),
                    "distinct": len(set(coords)), "same_coordinates": set(coords) == kafka_coords},
        "notifications": {"outbox": outbox, "stored": int(stored), "deliveries": int(deliveries)},
        "lag_samples": sampler.samples,
    }  # fmt: skip
    ok = (report["decisions"]["lost"] == 0 and report["decisions"]["duplicated"] == 0
          and report["decisions"]["in_postgres"] == len(truth) and report["iceberg"]["same_coordinates"]
          and report["iceberg"]["lake_rows"] == report["iceberg"]["distinct"]
          and int(stored) == outbox and all(r["recovered_after_s"] is not None for r in recovery.values()))  # fmt: skip
    report["result"] = "PASS" if ok else "FAIL"
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "b2-chaos.json").write_text(json.dumps(report, indent=2) + "\n")
    _chart(sampler.samples, fired)
    assert ok, {k: v for k, v in report.items() if k != "lag_samples"}


def _chart(samples: list[dict[str, Any]], fired: list[dict[str, Any]]) -> None:
    from pulse.observability import charts as style

    fig, ax = style.figure(
        "B2: consumer lag through each fault (Tier B, Chaos Mesh)",
        "records behind per consumer group; vertical lines mark the injected faults",
    )
    for slot, group in enumerate(GROUPS):
        xs = [s["t"] for s in samples if isinstance(s.get(group), int)]
        ys = [s[group] for s in samples if isinstance(s.get(group), int)]
        style.line(ax, xs, ys, slot=slot, label=group)
    for i, f in enumerate(fired):
        style.vreference(ax, f["at_s"], f["fault"], ["--", "-.", ":", "-"][i % 4])
    ax.set_xlabel("seconds since load started")
    ax.set_ylabel("records behind")
    style.legend_below(ax, ncol=4)
    style.save(fig, "b2-lag-through-faults")
