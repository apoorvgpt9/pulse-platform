"""Spike 3: the Flink Kubernetes Operator deploys a Flink 2.3 job on the kind cluster."""

from __future__ import annotations

import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from .conftest import ROOT, record

pytestmark = [pytest.mark.kind, pytest.mark.spike, pytest.mark.slow]
KUBECTL = str(ROOT / ".tools" / "kubectl" / "kubectl")
MANIFEST = Path(__file__).parent / "k8s" / "flink-statemachine.yaml"


def kubectl(*args: str) -> str:
    env = {**os.environ, "KUBECONFIG": str(ROOT / ".data" / "kubeconfig")}
    return subprocess.run([KUBECTL, *args], capture_output=True, text=True, check=True, env=env).stdout


def test_operator_runs_flink_job_on_kind() -> None:
    if not (ROOT / ".data" / "kubeconfig").exists():
        pytest.skip("kind cluster not running (make cluster-up)")
    kubectl("apply", "-f", str(MANIFEST))
    t0 = time.monotonic()
    state, lifecycle = "", ""
    while time.monotonic() - t0 < 600:
        fd = json.loads(kubectl("-n", "spikes", "get", "flinkdeployment", "spike-statemachine", "-o", "json"))
        status = fd.get("status", {})
        state = status.get("jobStatus", {}).get("state", "")
        lifecycle = status.get("lifecycleState", "")
        if state == "RUNNING" and lifecycle == "STABLE":
            break
        time.sleep(5)
    seconds = round(time.monotonic() - t0, 1)
    pods = kubectl("-n", "spikes", "get", "pods", "-o", "wide")
    record(
        "spike3-flink-operator-kind",
        {
            "operator": "flink-kubernetes-operator 1.16.1 (Helm, webhook off for the spike)",
            "flink_image": "flink:2.3.0-java21",
            "job_state": state,
            "lifecycle_state": lifecycle,
            "seconds_to_running": seconds,
            "pods": pods.strip().splitlines(),
            "result": "PASS" if state == "RUNNING" else "FAIL",
        },
    )
    assert state == "RUNNING", pods
