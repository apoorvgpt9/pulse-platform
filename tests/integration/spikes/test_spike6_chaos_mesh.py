"""Spike 6: Chaos Mesh pod-kill on kind. Kill the spike Flink job's TaskManager; the operator/Flink must
replace it and the job must return to RUNNING."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from .conftest import ROOT, record
from .test_spike3_flink_operator_kind import kubectl

pytestmark = [pytest.mark.kind, pytest.mark.spike, pytest.mark.slow]
CHAOS = Path(__file__).parent / "k8s" / "podchaos-tm-kill.yaml"


def _tm_uids() -> set[str]:
    pods = json.loads(kubectl("-n", "spikes", "get", "pods", "-l", "component=taskmanager", "-o", "json"))
    return {p["metadata"]["uid"] for p in pods["items"] if p["status"].get("phase") == "Running"}


PROXY = "/api/v1/namespaces/spikes/services/spike-statemachine-rest:8081/proxy"


def _flink_job() -> tuple[str, int]:
    """Job state and restart count straight from the JobManager REST API (via the API-server proxy)."""
    jobs = json.loads(kubectl("get", "--raw", f"{PROXY}/jobs/overview"))["jobs"]
    job = jobs[0]
    metric = json.loads(kubectl("get", "--raw", f"{PROXY}/jobs/{job['jid']}/metrics?get=numRestarts"))
    restarts = int(float(metric[0]["value"])) if metric else 0
    return str(job["state"]), restarts


def test_chaos_mesh_pod_kill_taskmanager() -> None:
    if not (ROOT / ".data" / "kubeconfig").exists():
        pytest.skip("kind cluster not running")
    before = _tm_uids()
    assert before, "spike 3 job must be running first"
    _, restarts_before = _flink_job()
    kubectl("delete", "-f", str(CHAOS), "--ignore-not-found")
    t0 = time.monotonic()
    kubectl("apply", "-f", str(CHAOS))
    replaced_at = recovered_at = None
    states: list[str] = []
    while time.monotonic() - t0 < 300:
        now = _tm_uids()
        st, restarts = _flink_job()
        if not states or states[-1] != st:
            states.append(st)
        if replaced_at is None and now and not (now & before):
            replaced_at = time.monotonic() - t0
        if replaced_at is not None and st == "RUNNING" and restarts > restarts_before:
            recovered_at = time.monotonic() - t0
            break
        time.sleep(1)
    chaos = json.loads(kubectl("-n", "spikes", "get", "podchaos", "spike-tm-kill", "-o", "json"))
    record(
        "spike6-chaos-mesh-pod-kill",
        {
            "chaos_mesh": "2.8.9 (images from ghcr.io; chart default cr.chaos-mesh.dev not mirrored)",
            "target": "Flink TaskManager of spike-statemachine",
            "taskmanager_replaced_after_s": round(replaced_at, 1) if replaced_at else None,
            "job_running_again_after_s": round(recovered_at, 1) if recovered_at else None,
            "job_states_seen": states,
            "flink_num_restarts_before": restarts_before,
            "flink_num_restarts_after": _flink_job()[1],
            "chaos_records": [
                r.get("phase") for r in chaos.get("status", {}).get("experiment", {}).get("containerRecords", [])
            ],
            "result": "PASS" if recovered_at else "FAIL",
        },
    )
    kubectl("delete", "-f", str(CHAOS), "--ignore-not-found")
    assert replaced_at is not None and recovered_at is not None
