"""Spike 7: Argo CD syncs an application from the in-cluster Gitea mirror (no GitHub credentials)."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest

from .conftest import ROOT, record
from .test_spike3_flink_operator_kind import kubectl

pytestmark = [pytest.mark.kind, pytest.mark.spike, pytest.mark.slow]
APP = Path(__file__).parent / "k8s" / "argocd-app.yaml"


def test_argocd_syncs_from_gitea() -> None:
    if not (ROOT / ".data" / "kubeconfig").exists():
        pytest.skip("kind cluster not running")
    kubectl("delete", "configmap", "argocd-spike", "-n", "spikes", "--ignore-not-found")
    t0 = time.monotonic()
    kubectl("apply", "-f", str(APP))
    sync = health = revision = ""
    while time.monotonic() - t0 < 300:
        app = json.loads(kubectl("-n", "argocd", "get", "application", "spike-gitops", "-o", "json"))
        st = app.get("status", {})
        sync = st.get("sync", {}).get("status", "")
        health = st.get("health", {}).get("status", "")
        revision = st.get("sync", {}).get("revision", "")
        if sync == "Synced" and health == "Healthy":
            break
        time.sleep(3)
    seconds = round(time.monotonic() - t0, 1)
    cm = json.loads(kubectl("-n", "spikes", "get", "configmap", "argocd-spike", "-o", "json"))
    record(
        "spike7-argocd-gitea",
        {
            "argocd": "3.6.3 (chart 10.20.0; dex, notifications, applicationset off; valkey cache)",
            "repo": "http://gitea-http.gitea.svc:3000/pulse-admin/pulse-platform.git",
            "sync_status": sync,
            "health_status": health,
            "synced_revision": revision[:12],
            "seconds_to_synced": seconds,
            "configmap_data": cm.get("data"),
            "result": "PASS" if sync == "Synced" and cm.get("data", {}).get("synced-by") == "argocd" else "FAIL",
        },
    )
    assert sync == "Synced" and health == "Healthy"
    assert cm["data"]["synced-by"] == "argocd"
