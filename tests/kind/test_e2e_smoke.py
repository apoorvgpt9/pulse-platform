"""Tier B smoke test (`make e2e-b-smoke`, PLAN.md Phase 11): the decision path works end to end on kind.

From the host, through the TLS node-port listener and port-forwards (`tools/kind/host-access.sh`): load a small
day's policies into the cluster's policy admin database (Debezium streams them), replay its requests and stay
events into the cluster's Kafka, and check that every request gets exactly one decision, in Postgres and on the
decisions topic, made by pods (Flink session jobs and the decision-service StatefulSet) reconciled by Argo CD.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import psycopg
import pytest

ROOT = Path(__file__).resolve().parents[2]
ENV = ROOT / ".data" / "kind" / "env"
pytestmark = [pytest.mark.kind, pytest.mark.slow, pytest.mark.timeout(1500)]


def load_host_env() -> None:
    if not ENV.exists():
        pytest.skip("no Tier B host access (tools/kind/host-access.sh)")
    for line in ENV.read_text().splitlines():
        if line.startswith("export "):
            k, _, v = line[7:].partition("=")
            os.environ[k] = v


def test_requests_are_decided_once_on_kind(tmp_path: Path) -> None:
    load_host_env()
    from pulse.common.avro import AvroSerde, RegistryClient, load_schema
    from pulse.common.config import profile
    from pulse.generator.engine import Engine, Window
    from pulse.generator.profile import load_profile
    from pulse.generator.sinks import generate_files
    from pulse.generator.world import World
    from pulse.replay import files, harness
    from tests.conftest import ANCHOR_MS

    cfg = profile()
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 1.0, "preauths_per_day": 400})
    data = tmp_path / "smoke"
    generate_files(Engine(World(p, p.seed_default + 11, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
        before = int(c.execute("SELECT count(*) FROM decisions WHERE decision_version = 0").fetchone()[0])  # type: ignore[index]
    seed = files.load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    time.sleep(30)  # Debezium streams the seed; the temporal join absorbs it before traffic arrives
    stats = files.replay(data, speed=2400.0, streams=("preauth.requested", "provider.status", "stay.events"))
    requests = {str(r["request_id"]) for r in harness.read_all(
        "preauth.requested", AvroSerde(RegistryClient(cfg["registry"]["url"]), "preauth.requested",
                                       load_schema("preauth.requested")).deserialize)}  # fmt: skip
    deadline = time.monotonic() + 600
    decided: set[str] = set()
    while time.monotonic() < deadline:
        with psycopg.connect(cfg["postgres"]["pulse_dsn"], autocommit=True) as c:
            decided = {str(r[0]) for r in c.execute("SELECT request_id FROM decisions WHERE decision_version = 0")}
        if requests <= decided:
            break
        time.sleep(5)
    reg = RegistryClient(cfg["registry"]["url"])
    topic = [d for d in harness.read_all("decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)
             if d["decision_version"] == 0 and str(d["request_id"]) in requests]  # fmt: skip
    per_request: dict[str, int] = {}
    for d in topic:
        per_request[str(d["request_id"])] = per_request.get(str(d["request_id"]), 0) + 1
    report: dict[str, Any] = {
        "seed_rows": seed, "replayed": stats["sent"], "requests": len(requests),
        "decided_in_postgres": len(requests & decided), "decision_records_in_topic": len(topic),
        "max_records_per_request": max(per_request.values()) if per_request else 0, "decisions_before": before,
    }  # fmt: skip
    out = ROOT / "docs" / "_generated" / "kind"
    out.mkdir(parents=True, exist_ok=True)
    report["result"] = "PASS" if (report["decided_in_postgres"] == len(requests) == len(per_request)
                                  and report["max_records_per_request"] == 1) else "FAIL"  # fmt: skip
    (out / "e2e-smoke.json").write_text(json.dumps(report, indent=2) + "\n")
    assert report["result"] == "PASS", report
