"""B5: schema evolution with no downtime (PLAN.md §1.1), at Tier A.

Under a paced replay (live traffic), the hospital gateway moves ``preauth.requested`` from schema v1 to v2 (a
compatible change: an optional field with a default) halfway through. The consumers keep running: the Flink
temporal-policy and request-features jobs and the decision service are never restarted, the dead-letter topics
do not grow, and every request, v1 or v2, is decided. Then a breaking v3 (a field renamed and retyped) is
attempted: the schema registry refuses it (409), and so does the CI contract gate (``tools/schemas_check.py``).
Evidence: ``docs/_generated/b5/b5-schema-evolution.json``. The registry is left as it was (v2 deleted).
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import psycopg
import pytest
from confluent_kafka import Producer

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.common.kafka import producer_config
from pulse.decision import store as dstore
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import files, harness, pipelines
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.acceptance, pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests" / "contract" / "fixtures" / "b5"
GENERATED = ROOT / "docs" / "_generated" / "b5"
SUBJECT = "preauth.requested-value"
SPEED = 1200.0
DLQS = ["preauth.requested.dlq", "stay.events.dlq", "preauth.enriched.dlq"]


def _gate() -> ModuleType:
    spec = importlib.util.spec_from_file_location("schemas_check", ROOT / "tools" / "schemas_check.py")
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _restarts(flink: harness.Flink, job_id: str) -> int:
    r = httpx.get(f"{flink.rest}/jobs/{job_id}", timeout=30).json()
    for v in ("numRestarts", "num-restarts"):
        if v in r:
            return int(r[v])
    m = httpx.get(f"{flink.rest}/jobs/{job_id}/metrics?get=numRestarts", timeout=30).json()
    return int(float(m[0]["value"])) if m else -1


def _produce_v1_then_v2(data: Path, registry: RegistryClient) -> dict[str, Any]:
    """The paced replay of ``files.replay``, except that requests switch to v2 halfway through the window."""
    v2_schema = json.loads((FIX / "preauth.requested.v2.avsc").read_text())
    streams = ("preauth.requested", "provider.status", "stay.events")
    sers = {s: AvroSerde(registry, s, load_schema(s)) for s in streams}
    v2 = AvroSerde(registry, "preauth.requested", v2_schema)  # registers v2: the rollout itself
    rows = list(files.merged(data, streams))
    t_first = int(rows[0][1]["_deliver_at"])
    t_switch = t_first + (int(rows[-1][1]["_deliver_at"]) - t_first) // 2
    producer = Producer(producer_config("pulse-b5-gateway"))
    sent = {"v1": 0, "v2": 0, "other": 0}
    wall0 = time.monotonic()
    switched_at: float | None = None
    for stream, row in rows:
        due = wall0 + (int(row["_deliver_at"]) - t_first) / 1000.0 / SPEED
        delay = due - time.monotonic()
        if delay > 0.002:
            time.sleep(delay)
        value = {k: v for k, v in row.items() if k not in files.META}
        if stream == "preauth.requested" and int(row["_deliver_at"]) >= t_switch:
            if switched_at is None:
                switched_at = time.monotonic() - wall0
            value["preauth_form_version"] = "2026.12-v2"
            payload, kind = v2.serialize(value), "v2"
        else:
            payload, kind = sers[stream].serialize(value), "v1" if stream == "preauth.requested" else "other"
        producer.produce(stream, key=str(row["_key"]).encode(), value=payload)
        sent[kind] += 1
        if sum(sent.values()) % 2000 == 0:
            producer.poll(0)
    producer.flush(60)
    return {
        "sent": sent, "v2_schema_id": v2.schema_id, "v1_schema_id": sers["preauth.requested"].schema_id,
        "switched_after_s": round(switched_at or 0.0, 1), "seconds": round(time.monotonic() - wall0, 1),
    }  # fmt: skip


def _delete_version(url: str, version: int) -> None:
    for permanent in ("false", "true"):  # soft, then hard delete (Confluent API semantics)
        httpx.delete(f"{url}/subjects/{SUBJECT}/versions/{version}", params={"permanent": permanent}, timeout=30)


def test_b5_v2_rolls_out_without_restarts_and_v3_is_rejected(tmp_path: Path) -> None:
    cfg = profile()
    url = cfg["registry"]["url"]
    reg = RegistryClient(url)
    versions_before = httpx.get(f"{url}/subjects/{SUBJECT}/versions", timeout=30).json()
    data = tmp_path / "b5"
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 1.0})
    generate_files(Engine(World(p, p.seed_default + 55, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    dsn = cfg["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    procs: dict[str, subprocess.Popen[str]] = {}

    def start(rid: str) -> None:
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-b5-{rid}", "--instance",
             f"b5-{rid}"], cwd=ROOT, env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)  # fmt: skip
        harness.wait_group_ready(f"decision-b5-{rid}")

    report: dict[str, Any] = {}
    try:
        pipe = pipelines.run_until_enriched(data, cancel=False, before_replay=start,
                                            produce=lambda: _produce_v1_then_v2(data, reg))  # fmt: skip
        flink = harness.Flink()
        enriched = harness.end_offsets("preauth.enriched")
        deadline = time.monotonic() + 600
        while True:
            with psycopg.connect(dsn, autocommit=True) as c:
                decided = int(c.execute("SELECT count(*) FROM decisions WHERE decision_version = 0").fetchone()[0])  # type: ignore[index]
            if decided >= enriched or time.monotonic() > deadline:
                break
            time.sleep(3)
        decide = procs["decide"]
        restarts = {name: _restarts(flink, jid) for name, jid in pipe["jobs"].items()}
        dlq = {t: harness.end_offsets(t) for t in DLQS}
        decision_service_alive = decide.poll() is None
        # every request, v1 or v2, decided: read the topic with the v2 reader (v1 records get the default null)
        v2_reader = AvroSerde(reg, "preauth.requested", json.loads((FIX / "preauth.requested.v2.avsc").read_text()),
                              auto_register=False)  # fmt: skip
        requests = harness.read_all("preauth.requested", v2_reader.deserialize)
        with psycopg.connect(dsn, autocommit=True) as c:
            decided_ids = {str(r[0]) for r in c.execute("SELECT request_id FROM decisions WHERE decision_version = 0")}
        by_version = {"v1": 0, "v2": 0}
        undecided_by_version = {"v1": 0, "v2": 0}
        for r in requests:
            ver = "v2" if r.get("preauth_form_version") else "v1"
            by_version[ver] += 1
            undecided_by_version[ver] += str(r["request_id"]) not in decided_ids
        undecided = sum(undecided_by_version.values())
        # 3. the breaking v3: refused by the registry and by the CI gate
        v3 = (FIX / "preauth.requested.v3-breaking.avsc").read_text()
        r3 = httpx.post(f"{url}/subjects/{SUBJECT}/versions", json={"schema": v3}, timeout=30,
                        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})  # fmt: skip
        root = tmp_path / "schemas"
        (root / "preauth.requested").mkdir(parents=True)
        shutil.copy(ROOT / "schemas" / "avro" / "preauth.requested" / "v1.avsc", root / "preauth.requested" / "v1.avsc")
        shutil.copy(FIX / "preauth.requested.v2.avsc", root / "preauth.requested" / "v2.avsc")
        shutil.copy(FIX / "preauth.requested.v3-breaking.avsc", root / "preauth.requested" / "v3.avsc")
        gate_rc = _gate().main(["--registry", url, "--root", str(root)])
        report = {
            "requests": len(requests), "requests_by_schema": by_version, "undecided": undecided,
            "undecided_by_schema": undecided_by_version, "producer": pipe["replay"],
            "flink_restarts": restarts, "decision_service_restarted": not decision_service_alive,
            "dlq_records": dlq, "registry_v3_status": r3.status_code, "registry_v3_message": r3.text[:300],
            "ci_gate_exit_code_with_v3": gate_rc, "versions_before": versions_before,
            "versions_after_rollout": httpx.get(f"{url}/subjects/{SUBJECT}/versions", timeout=30).json(),
        }  # fmt: skip
        ok = (undecided == 0 and all(v == 0 for v in restarts.values()) and decision_service_alive
              and all(v == 0 for v in dlq.values()) and r3.status_code == 409 and gate_rc == 1
              and pipe["replay"]["sent"]["v2"] > 0)  # fmt: skip
        report["result"] = "PASS" if ok else "FAIL"
        GENERATED.mkdir(parents=True, exist_ok=True)
        (GENERATED / "b5-schema-evolution.json").write_text(json.dumps(report, indent=2) + "\n")
    finally:
        harness.Flink().cancel_all()
        if "decide" in procs:
            procs["decide"].send_signal(signal.SIGTERM)
            try:
                procs["decide"].communicate(timeout=60)
            except subprocess.TimeoutExpired:
                procs["decide"].kill()
        for v in httpx.get(f"{url}/subjects/{SUBJECT}/versions", timeout=30).json():
            if v not in versions_before:
                _delete_version(url, int(v))  # leave the registry as the repository defines it
    assert report.get("producer", {}).get("sent", {}).get("v2", 0) > 0, report
    assert report["undecided"] == 0, report
    assert all(v == 0 for v in report["flink_restarts"].values()), report
    assert not report["decision_service_restarted"], report
    assert all(v == 0 for v in report["dlq_records"].values()), report
    assert report["registry_v3_status"] == 409, report
    assert report["ci_gate_exit_code_with_v3"] == 1, report
