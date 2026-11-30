"""B5 at Tier B: a rolling schema upgrade under load on kind (PLAN.md Phase 12 DoD).

The same experiment as the Tier A test (tests/acceptance/test_b5_schema_evolution.py), against the cluster that
Argo CD runs: under a paced replay through the TLS node-port listener, the hospital gateway (the host harness)
moves `preauth.requested` from schema v1 to v2 halfway through. The in-cluster consumers (the temporal-policy and
request-features Flink session jobs, the decision-service StatefulSet) are never restarted: their restart counts,
pod identities and container restart counts are compared before and after; the dead-letter topics do not grow;
every request, v1 or v2, is decided. Then a breaking v3 is refused by the cluster's registry (409) and by the CI
gate. The registry is left as the repository defines it (v2 deleted).

Autoscaling is frozen for the rollout window. The Flink autoscaler (ADR 0009) redeploys a job when it rescales
it (stop with savepoint, resubmit); in the first Tier B run it rescaled request-features 2 -> 4 mid-rollout, which
is a consumer restart that has nothing to do with the schema change (kept as
b5-schema-evolution-kind-run1-autoscaler-rescale.json). As an operator would during a schema rollout, the test
suspends Argo CD's auto-sync for `flink-jobs`, puts the two consumer jobs' autoscalers in advisor mode
(`job.autoscaler.scaling.enabled: false`; the operator applies it without redeploying the jobs) and restores
both afterwards (the key is removed explicitly: Argo CD's server-side diff does not see a field that another
field manager added, so self-heal alone would leave it).

Evidence: docs/_generated/b5/b5-schema-evolution-kind.json.
"""

from __future__ import annotations

import json
import shutil
import time
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from tests.kind.test_b2_chaos import kubectl
from tests.kind.test_e2e_smoke import load_host_env

ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "b5"
FLINK_REST = "http://localhost:18082"  # tools/kind/host-access.sh forwards the session cluster's REST API
JOBS = ("pulse-temporal-policy", "pulse-request-features")
pytestmark = [pytest.mark.kind, pytest.mark.acceptance, pytest.mark.slow, pytest.mark.timeout(1800)]


def _flink_restarts() -> dict[str, int]:
    jobs = httpx.get(f"{FLINK_REST}/jobs/overview", timeout=30).json()["jobs"]
    out = {}
    for name in JOBS:
        running = [j for j in jobs if j["name"] == name and j["state"] == "RUNNING"]
        assert running, f"{name} is not running"
        jid = running[0]["jid"]
        m = httpx.get(f"{FLINK_REST}/jobs/{jid}/metrics?get=numRestarts", timeout=30).json()
        out[f"{name}:{jid[:8]}"] = int(float(m[0]["value"])) if m else -1
    return out


def _decision_pods() -> dict[str, tuple[str, int]]:
    pods = json.loads(kubectl("-n", "pulse", "get", "pods", "-l", "app=decision-service", "-o", "json"))["items"]
    out: dict[str, tuple[str, int]] = {}
    for p in pods:
        restarts = sum(c["restartCount"] for c in p["status"]["containerStatuses"])
        out[p["metadata"]["name"]] = (p["metadata"]["uid"], restarts)
    return out


SESSION_JOBS = ("temporal-policy", "request-features")


def _wait_running(timeout_s: float = 300) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        jobs = httpx.get(f"{FLINK_REST}/jobs/overview", timeout=30).json()["jobs"]
        if all(any(j["name"] == n and j["state"] == "RUNNING" for j in jobs) for n in JOBS):
            states = [json.loads(kubectl("-n", "pulse", "get", "flinksessionjob", n, "-o", "json"))["status"]
                      for n in SESSION_JOBS]  # fmt: skip
            if all(st.get("lifecycleState") == "STABLE" for st in states):
                return
        time.sleep(5)
    raise RuntimeError("session jobs not RUNNING/STABLE")


AUTOMATED_OFF = '{"spec":{"syncPolicy":{"automated":null}}}'
AUTOMATED_ON = '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}'


def _freeze_autoscaling(frozen: bool) -> None:
    """Freeze or release the Flink autoscaler for a rollout window. The app-of-apps (`pulse-root`) manages the
    `flink-jobs` Application, so both stop auto-syncing first, or self-heal would undo the freeze mid-run."""
    if frozen:
        for app in ("pulse-root", "flink-jobs"):
            kubectl("-n", "argocd", "patch", "application", app, "--type", "merge", "-p", AUTOMATED_OFF)
        for n in SESSION_JOBS:
            kubectl("-n", "pulse", "patch", "flinksessionjob", n, "--type", "merge",
                    "-p", '{"spec":{"flinkConfiguration":{"job.autoscaler.scaling.enabled":"false"}}}')  # fmt: skip
        time.sleep(20)  # the operator suspends (savepoint) and resubmits
    else:  # remove the key explicitly: Argo CD's server-side diff ignores a field another manager added
        for n in SESSION_JOBS:
            kubectl("-n", "pulse", "patch", "flinksessionjob", n, "--type", "json", "-p",
                    '[{"op":"remove","path":"/spec/flinkConfiguration/job.autoscaler.scaling.enabled"}]')  # fmt: skip
        for app in ("flink-jobs", "pulse-root"):
            kubectl("-n", "argocd", "patch", "application", app, "--type", "merge", "-p", AUTOMATED_ON)
        time.sleep(20)
    _wait_running()


def test_b5_rolling_schema_upgrade_on_kind(tmp_path: Path) -> None:
    load_host_env()
    import pyarrow.parquet as pq

    from pulse.common.avro import AvroSerde, RegistryClient
    from pulse.common.config import profile
    from pulse.generator.engine import Engine, Window
    from pulse.generator.profile import load_profile
    from pulse.generator.sinks import generate_files
    from pulse.generator.world import World
    from pulse.replay import files, harness
    from tests.acceptance import test_b5_schema_evolution as b5
    from tests.conftest import ANCHOR_MS

    cfg = profile()
    url = cfg["registry"]["url"]
    reg = RegistryClient(url)
    versions_before = httpx.get(f"{url}/subjects/{b5.SUBJECT}/versions", timeout=30).json()
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 1.0})
    seed = p.seed_default + 55 + int(time.time()) % 1_000_000  # fresh request ids: the topics keep earlier runs
    data = tmp_path / "b5"
    generate_files(Engine(World(p, seed, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    _freeze_autoscaling(True)
    files.load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    time.sleep(30)  # Debezium streams the seed; the temporal join absorbs it before traffic arrives
    restarts_before, pods_before = _flink_restarts(), _decision_pods()
    dlq_before = {t: harness.end_offsets(t) for t in b5.DLQS}
    report: dict[str, Any] = {"seed": seed}
    try:
        produced = b5._produce_v1_then_v2(data, reg)
        v2_reader = AvroSerde(reg, "preauth.requested", json.loads((b5.FIX / "preauth.requested.v2.avsc").read_text()),
                              auto_register=False)  # fmt: skip
        truth = {str(r["request_id"]) for r in pq.read_table(data / "ground_truth_requests.parquet").to_pylist()}
        mine = {str(r["request_id"]): r for r in harness.read_all("preauth.requested", v2_reader.deserialize)
                if str(r["request_id"]) in truth}  # fmt: skip
        deadline = time.monotonic() + 600
        decided: set[str] = set()
        while time.monotonic() < deadline:
            with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
                decided = {str(r[0]) for r in c.execute("SELECT request_id FROM decisions WHERE decision_version = 0")}
            if set(mine) <= decided:
                break
            time.sleep(5)
        by_version = {"v1": 0, "v2": 0}
        undecided_by_version = {"v1": 0, "v2": 0}
        for rid, r in mine.items():
            ver = "v2" if r.get("preauth_form_version") else "v1"
            by_version[ver] += 1
            undecided_by_version[ver] += rid not in decided
        restarts_after, pods_after = _flink_restarts(), _decision_pods()
        dlq_after = {t: harness.end_offsets(t) for t in b5.DLQS}
        v3 = (b5.FIX / "preauth.requested.v3-breaking.avsc").read_text()
        r3 = httpx.post(f"{url}/subjects/{b5.SUBJECT}/versions", json={"schema": v3}, timeout=30,
                        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})  # fmt: skip
        root = tmp_path / "schemas"
        (root / "preauth.requested").mkdir(parents=True)
        shutil.copy(ROOT / "schemas" / "avro" / "preauth.requested" / "v1.avsc", root / "preauth.requested" / "v1.avsc")
        shutil.copy(b5.FIX / "preauth.requested.v2.avsc", root / "preauth.requested" / "v2.avsc")
        shutil.copy(b5.FIX / "preauth.requested.v3-breaking.avsc", root / "preauth.requested" / "v3.avsc")
        gate_rc = b5._gate().main(["--registry", url, "--root", str(root)])
        dlq_growth = {t: dlq_after[t] - dlq_before[t] for t in b5.DLQS}
        report.update({
            "tier": "B (kind, Argo CD)", "autoscaling": "frozen for the rollout window (advisor mode)",
            "requests": len(mine), "requests_by_schema": by_version,
            "undecided_by_schema": undecided_by_version, "producer": produced,
            "flink_restarts_before": restarts_before, "flink_restarts_after": restarts_after,
            "decision_pods_before": pods_before, "decision_pods_after": pods_after,
            "dlq_growth": dlq_growth, "registry_v3_status": r3.status_code, "ci_gate_exit_code_with_v3": gate_rc,
        })  # fmt: skip
        ok = (sum(undecided_by_version.values()) == 0 and produced["sent"]["v2"] > 0 and len(mine) > 0
              and restarts_after == restarts_before
              and all(pods_after.get(n) == v for n, v in pods_before.items())  # KEDA may add pods
              and all(v == 0 for v in dlq_growth.values()) and r3.status_code == 409 and gate_rc == 1)  # fmt: skip
        report["result"] = "PASS" if ok else "FAIL"
        GENERATED.mkdir(parents=True, exist_ok=True)
        (GENERATED / "b5-schema-evolution-kind.json").write_text(json.dumps(report, indent=2) + "\n")
    finally:
        for v in httpx.get(f"{url}/subjects/{b5.SUBJECT}/versions", timeout=30).json():
            if v not in versions_before:
                b5._delete_version(url, int(v))
        _freeze_autoscaling(False)
    assert report.get("result") == "PASS", report
