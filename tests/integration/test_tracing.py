"""Phase 10 DoD at Tier A: a single request's trace shows every hop of the decision path, with its timing.

The pipeline runs with tracing on (W3C ``traceparent`` in Kafka headers, OTLP/HTTP to Tempo): the replayer records
the root span ``hospital.submit``; the temporal-policy job ``temporal-join``; the request-features job
``request-features``; the decision service ``decide``. Each hop's span starts at its input's broker timestamp and
ends when it emits, so the chain tiles the request's journey. The test fetches sampled traces from Tempo's API
and asserts the parent-child chain, the ordering and the per-hop durations, then records them
(``docs/_generated/phase10/trace-span-chain.json``).
"""

from __future__ import annotations

import base64
import itertools
import json
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import store as dstore
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness, pipelines
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "phase10"
OTLP = "http://127.0.0.1:4318/v1/traces"
TEMPO = "http://127.0.0.1:3200"
CHAIN = ["hospital.submit", "temporal-join", "request-features", "decide"]
SAMPLE = 12


def _hex(v: str) -> str:
    """Tempo returns OTLP JSON ids as base64 (protobuf bytes) or hex; normalise to hex."""
    if len(v) in (16, 32) and all(c in "0123456789abcdef" for c in v.lower()):
        return v.lower()
    return base64.b64decode(v).hex()


def _spans(trace_id: str) -> list[dict[str, Any]]:
    r = httpx.get(f"{TEMPO}/api/traces/{trace_id}", headers={"Accept": "application/json"}, timeout=30)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    body = r.json()
    out: list[dict[str, Any]] = []
    for batch in body.get("batches") or body.get("resourceSpans") or []:
        service = next((a["value"].get("stringValue") for a in batch.get("resource", {}).get("attributes", [])
                        if a["key"] == "service.name"), None)  # fmt: skip
        for scope in batch.get("scopeSpans") or batch.get("instrumentationLibrarySpans") or []:
            out.extend({"name": s["name"], "span_id": _hex(s["spanId"]),
                        "parent": _hex(s["parentSpanId"]) if s.get("parentSpanId") else None,
                        "start": int(s["startTimeUnixNano"]), "end": int(s["endTimeUnixNano"]),
                        "service": service} for s in scope.get("spans", []))  # fmt: skip
    return out


@pytest.fixture(scope="module")
def traced(tmp_path_factory: pytest.TempPathFactory) -> Any:
    try:
        httpx.get(f"{TEMPO}/ready", timeout=5).raise_for_status()
    except Exception as e:
        pytest.skip(f"Tempo not running ({e}); `process-compose process start tempo`")
    data = tmp_path_factory.mktemp("tracing")
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 1.0})
    generate_files(Engine(World(p, p.seed_default + 90, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    os.environ["PULSE_OTLP_ENDPOINT"] = OTLP  # the in-process replayer records the root spans
    procs: dict[str, subprocess.Popen[str]] = {}

    def start(rid: str) -> None:
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-tr-{rid}", "--instance",
             f"tr-{rid}"], cwd=ROOT, env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)  # fmt: skip
        harness.wait_group_ready(f"decision-tr-{rid}")  # model loaded, partitions assigned

    try:
        pipelines.run_until_enriched(data, speed=1200.0, cancel=True, before_replay=start,
                                     job_args=("--otlp-endpoint", OTLP))  # fmt: skip
    finally:
        os.environ.pop("PULSE_OTLP_ENDPOINT", None)
    enriched = harness.end_offsets("preauth.enriched")
    t0 = time.monotonic()
    while _db_count("SELECT count(*) FROM decisions WHERE decision_version = 0") < enriched:
        assert time.monotonic() - t0 < 600, "requests not decided"
        time.sleep(3)
    time.sleep(5)  # the services' batch span processors flush every second
    decide = procs["decide"]
    decide.send_signal(signal.SIGTERM)  # flushes the decision service's spans
    try:
        decide.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        decide.kill()
    return {"enriched": enriched}


def _db_count(sql: str) -> int:
    with psycopg.connect(profile()["postgres"]["pulse_dsn"], autocommit=True) as c:
        return int(c.execute(sql).fetchone()[0])  # type: ignore[index]  # trusted: the test's own SQL


def test_a_request_trace_shows_every_hop_with_timing(traced: dict[str, Any]) -> None:
    serde = AvroSerde(RegistryClient(profile()["registry"]["url"]), "decisions", load_schema("decisions"))
    with psycopg.connect(profile()["postgres"]["pulse_dsn"], autocommit=True) as c:
        rows = c.execute("SELECT record FROM decisions WHERE decision_version = 0").fetchall()
    records = [serde.deserialize(bytes(r[0])) for r in rows]
    rng = random.Random(10)
    sample = rng.sample(records, SAMPLE)
    results: list[dict[str, Any]] = []
    failures: dict[str, str] = {}
    for d in sample:
        tid = str(d["trace_id"])
        spans: list[dict[str, Any]] = []
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            spans = _spans(tid)
            if {s["name"] for s in spans} >= set(CHAIN):
                break
            time.sleep(3)
        by_name = {s["name"]: s for s in spans}
        missing = [n for n in CHAIN if n not in by_name]
        if missing:
            failures[tid] = f"missing spans {missing} (have {sorted(by_name)})"
            continue
        chain = [by_name[n] for n in CHAIN]
        if chain[0]["parent"] is not None or chain[0]["span_id"] != tid[:16]:
            failures[tid] = "root span is not the request's deterministic root"
            continue
        broken = [f"{b['name']} parent {b['parent']} != {a['name']} {a['span_id']}"
                  for a, b in itertools.pairwise(chain) if b["parent"] != a["span_id"]]  # fmt: skip
        if broken:
            failures[tid] = "; ".join(broken)
            continue
        if any(s["end"] < s["start"] for s in chain):
            failures[tid] = "a span ends before it starts"
            continue
        hops = {s["name"]: round((s["end"] - s["start"]) / 1e6, 2) for s in chain[1:]}
        total_ms = round((chain[-1]["end"] - chain[0]["start"]) / 1e6, 2)
        results.append({"trace_id": tid, "request_id": d["request_id"], "hop_ms": hops, "end_to_end_ms": total_ms,
                        "services": [s["service"] for s in chain]})  # fmt: skip
    GENERATED.mkdir(parents=True, exist_ok=True)
    med = {n: sorted(r["hop_ms"][n] for r in results)[len(results) // 2] for n in CHAIN[1:]} if results else {}
    report = {"result": "PASS" if not failures else "FAIL", "sampled": SAMPLE, "complete_chains": len(results),
              "chain": CHAIN, "median_hop_ms": med, "traces": results, "failures": failures,
              "requests_decided": traced["enriched"]}  # fmt: skip
    (GENERATED / "trace-span-chain.json").write_text(json.dumps(report, indent=2) + "\n")
    assert not failures, failures
