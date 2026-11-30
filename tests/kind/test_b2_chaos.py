"""B2: exactly once under chaos (PLAN.md §1.1), at Tier B (kind, Chaos Mesh).

During load (a paced replay of a generated day into the cluster's Kafka, through the TLS node-port listener) four
faults are injected with Chaos Mesh: a Kafka broker pod is killed, the Flink TaskManager pod is killed, a
decision-service pod is killed, and one broker's network is cut. Then everything is reconciled against the
generator's ground truth:

- decisions: every request has exactly one automated decision in the topic (read_committed) and in Postgres;
- Iceberg: the lake holds every committed `decisions` record exactly once, with its coordinates;
- notifications: every decision's notification is stored once at the hospital side, however often delivered;
- recovery: consumer lag returns below its threshold after each fault (recovery time per fault).

The network fault. PLAN.md asks for 2 s of network delay into one broker. This machine's kernel has no netem
(CONFIG_NET_SCH_NETEM is not set, nor the prio qdisc), so every tc-based Chaos Mesh action (delay, loss,
bandwidth) fails with "unable to set tcs". The test therefore cuts the same broker off from every pod in the
namespace for 30 s (an iptables partition, applied on the peers' side): delay without bound for 30 s, a strictly
harsher fault, which also covers PLAN.md §8's "partition between a broker and the controller quorum" (every node
is a KRaft voter). Recorded in docs/STATUS.md.

Evidence: docs/_generated/b2/b2-chaos.json and the chart b2-lag-through-faults.png.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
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


def kubectl(*args: str, stdin: str | None = None, timeout: int = 60) -> str:
    env = {**os.environ, "KUBECONFIG": str(ROOT / ".data" / "kubeconfig")}
    r = subprocess.run([K, *args], input=stdin, capture_output=True, text=True, env=env, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr[-1000:]}")
    return r.stdout


def chaos(name: str, spec: dict[str, Any], kind: str = "PodChaos") -> None:
    doc = {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": kind,
           "metadata": {"name": name, "namespace": "pulse"}, "spec": spec}  # fmt: skip
    kubectl("apply", "-f", "-", stdin=json.dumps(doc))


def remove_chaos(kind: str, name: str) -> None:
    """Delete an experiment. The partition's record for the selected broker can never apply (no tc here), so its
    finalizer would wait forever: it is cleared once the experiment's own duration has recovered the peers."""
    if kind == "NetworkChaos":
        kubectl("patch", kind.lower(), name, "-n", "pulse", "--type", "merge", "-p",
                '{"metadata":{"finalizers":[]}}', timeout=30)  # fmt: skip
    kubectl("delete", kind.lower(), name, "-n", "pulse", "--ignore-not-found", "--wait=false", timeout=30)


def pod_kill(labels: dict[str, str]) -> dict[str, Any]:
    return {"action": "pod-kill", "mode": "one", "selector": {"namespaces": ["pulse"], "labelSelectors": labels}}


BROKER_2 = {"strimzi.io/cluster": "pulse", "strimzi.io/pod-name": "pulse-dual-role-2"}
FAULTS: list[tuple[float, str, str, dict[str, Any]]] = [
    (60, "kill-broker", "PodChaos",  # Strimzi 1.x runs brokers from StrimziPodSets: strimzi.io/pod-name
     pod_kill({"strimzi.io/cluster": "pulse", "strimzi.io/pod-name": "pulse-dual-role-1"})),
    (150, "kill-taskmanager", "PodChaos", pod_kill({"component": "taskmanager", "app": "pulse"})),
    (240, "kill-decision-service", "PodChaos",
     pod_kill({"app": "decision-service", "statefulset.kubernetes.io/pod-name": "decision-service-1"})),
    (330, "partition-broker", "NetworkChaos", {
        "action": "partition", "mode": "one", "duration": "30s", "direction": "both",
        "selector": {"namespaces": ["pulse"], "labelSelectors": BROKER_2},
        "target": {"mode": "all", "selector": {"namespaces": ["pulse"]}}}),
]  # fmt: skip


class Sampler:
    """Runs tests/kind/lag_sampler.py in its own process and restarts it if it dies (a native-library crash
    must not end the experiment); samples are JSON lines with wall-clock times."""

    def __init__(self, out: Path) -> None:
        self.out = out
        self.restarts = 0
        self.stop = threading.Event()
        self.proc: subprocess.Popen[bytes] | None = None
        self.thread = threading.Thread(target=self._supervise, daemon=True)

    def _spawn(self) -> subprocess.Popen[bytes]:
        args = [sys.executable, "-X", "faulthandler", "-m", "tests.kind.lag_sampler", str(self.out),
                *(f"{g}={t}" for g, t in GROUPS.items())]  # fmt: skip
        log = (self.out.parent / "lag_sampler.log").open("ab")
        return subprocess.Popen(args, cwd=ROOT, stdout=log, stderr=log)

    def _supervise(self) -> None:
        self.proc = self._spawn()
        while not self.stop.is_set():
            if self.proc.poll() is not None:
                self.restarts += 1
                self.proc = self._spawn()
            time.sleep(1)
        self.proc.terminate()
        self.proc.wait(timeout=10)

    def start(self) -> None:
        self.thread.start()

    def finish(self) -> None:
        self.stop.set()
        self.thread.join(timeout=30)

    def samples(self, t0: float) -> list[dict[str, Any]]:
        if not self.out.exists():
            return []
        rows = [json.loads(line) for line in self.out.read_text().splitlines() if line.strip()]
        return [{"t": round(r.pop("wall") - t0, 1), **r} for r in rows]


def _calm(row: dict[str, Any]) -> bool:
    return all(isinstance(row.get(g), int) and row[g] <= LAG_OK_RECORDS for g in GROUPS)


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
    # a fresh seed per run: the topics keep earlier runs' records, and the same seed would reuse request ids
    seed = p.seed_default + 22 + int(time.time()) % 1_000_000
    data = tmp_path / "b2"
    generate_files(Engine(World(p, seed, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    truth = {str(r["request_id"]) for r in pq.read_table(data / "ground_truth_requests.parquet").to_pylist()}
    with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
        c.execute("TRUNCATE decisions, outbox, hospital_inbox, review_cases, review_actions")
    files.load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    time.sleep(45)  # CDC snapshot streamed and absorbed by the temporal join
    sampler = Sampler(tmp_path / "lag.jsonl")
    t0 = time.time()
    sampler.start()
    fired: list[dict[str, Any]] = []

    def inject() -> None:
        for at, name, kind, spec in FAULTS:
            while time.time() - t0 < at:
                time.sleep(0.5)
            chaos(name, spec, kind)
            fired.append({"fault": name, "kind": kind, "at_s": round(time.time() - t0, 1)})

    injector = threading.Thread(target=inject, daemon=True)
    injector.start()
    stats = files.replay(data, speed=SPEED, streams=("preauth.requested", "provider.status", "stay.events"))
    injector.join(timeout=600)
    # drain: every group back under the threshold for 30 s, or give up after 15 minutes
    deadline = time.time() + 900
    calm_since: float | None = None
    while time.time() < deadline:
        rows = sampler.samples(t0)
        if rows and _calm(rows[-1]):
            calm_since = calm_since or time.time()
            if time.time() - calm_since > 30:
                break
        else:
            calm_since = None
        time.sleep(2)
    sampler.finish()
    samples = sampler.samples(t0)
    for _at, name, kind, _spec in FAULTS:
        remove_chaos(kind, name)

    # reconcile against the ground truth
    reg = RegistryClient(cfg["registry"]["url"])
    serde = AvroSerde(reg, "decisions", load_schema("decisions"))
    all_decisions = harness.read_all("decisions", serde.deserialize)
    mine = [d for d in all_decisions if d["decision_version"] == 0 and str(d["request_id"]) in truth]
    per_request: dict[str, int] = {}
    for d in mine:
        per_request[str(d["request_id"])] = per_request.get(str(d["request_id"]), 0) + 1
    with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
        in_db = {str(r[0]) for r in c.execute("SELECT request_id FROM decisions WHERE decision_version = 0")}
        outbox = int(c.execute("SELECT count(*) FROM outbox").fetchone()[0])  # type: ignore[index]
        row = c.execute("SELECT count(*), coalesce(sum(deliveries), 0) FROM hospital_inbox").fetchone()
        stored, deliveries = row if row else (0, 0)
    coords = lake.coordinates(["decisions"]).get("decisions", [])
    kafka_coords = {(d["_partition"], d["_offset"]) for d in all_decisions}
    recovery = {}
    for f in fired:
        after = [s for s in samples if s["t"] >= f["at_s"]]
        lags = [v for s in after[:60] for k, v in s.items() if k != "t" and isinstance(v, int)]
        back = next((s["t"] for s in after if _calm(s)), None)
        recovery[f["fault"]] = {"peak_lag_records": max(lags, default=0),
                                "recovered_after_s": None if back is None else round(back - f["at_s"], 1)}  # fmt: skip
    report = {
        "seed": seed, "requests_ground_truth": len(truth), "replayed": stats["sent"], "faults": fired,
        "network_fault_note": "2 s delay impossible here (no netem/prio qdisc in the kernel): 30 s partition",
        "recovery": recovery, "sampler_restarts": sampler.restarts,
        "decisions": {"lost": len(truth - set(per_request)),
                      "duplicated": sum(1 for v in per_request.values() if v > 1),
                      "in_postgres": len(truth & in_db)},
        "iceberg": {"kafka_records": len(kafka_coords), "lake_rows": len(coords),
                    "distinct": len(set(coords)), "same_coordinates": set(coords) == kafka_coords},
        "notifications": {"outbox": outbox, "stored": int(stored), "deliveries": int(deliveries)},
        "lag_samples": samples,
    }  # fmt: skip
    ok = (report["decisions"]["lost"] == 0 and report["decisions"]["duplicated"] == 0
          and report["decisions"]["in_postgres"] == len(truth) and report["iceberg"]["same_coordinates"]
          and report["iceberg"]["lake_rows"] == report["iceberg"]["distinct"]
          and int(stored) == outbox and all(r["recovered_after_s"] is not None for r in recovery.values()))  # fmt: skip
    report["result"] = "PASS" if ok else "FAIL"
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "b2-chaos.json").write_text(json.dumps(report, indent=2) + "\n")
    _chart(samples, fired)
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
