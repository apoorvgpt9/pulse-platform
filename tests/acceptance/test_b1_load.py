"""B1: fast decisions under load (PLAN.md §1.1). Tier A, the 4-core / 16 GB machine.

A live window of the `dev` profile at 10x its peak hour (flat peak: about 1,170 messages a second) is produced
to Kafka in real time, with the whole decision path running: temporal policy join, request features, window
features, the decision service, plus tracing to Tempo. The world's 2 million members and their policies are
seeded first (CDC snapshot), so every request finds its policy.

Passes when the p99 latency from a request's broker timestamp on ``preauth.requested`` to its decision's broker
timestamp on ``decisions`` stays within the budget (ASSUMPTIONS.md: p99 < 1,000 ms) for the automated path.
Outputs (``docs/_generated/b1/``): the latency histogram, the per-hop breakdown from sampled traces, and the
throughput over time, as JSON and charts.
"""

from __future__ import annotations

import base64
import json
import os
import random
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import store as dstore
from pulse.replay import harness, live, pipelines

pytestmark = [pytest.mark.acceptance, pytest.mark.integration, pytest.mark.slow, pytest.mark.load]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "b1"
MINUTES = float(os.environ.get("PULSE_B1_MINUTES", "10"))
BUDGET_P99_MS = 1000.0  # docs/ASSUMPTIONS.md section 1 (measured hardware); design target 700 ms
RAMP_S = 60  # the first minute (jobs warming their state and JIT) is reported but not gated
OTLP = "http://127.0.0.1:4318/v1/traces"
TEMPO = "http://127.0.0.1:3200"
HOPS = ["temporal-join", "request-features", "decide"]


def _pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, round(p / 100 * (len(xs) - 1))))] if xs else float("nan")


def _hex(v: str) -> str:
    if len(v) in (16, 32) and all(c in "0123456789abcdef" for c in v.lower()):
        return v.lower()
    return base64.b64decode(v).hex()


def _trace_hops(trace_id: str) -> dict[str, float] | None:
    r = httpx.get(f"{TEMPO}/api/traces/{trace_id}", headers={"Accept": "application/json"}, timeout=30)
    if r.status_code != 200:
        return None
    spans = {}
    for batch in r.json().get("batches") or []:
        for scope in batch.get("scopeSpans") or []:
            for s in scope.get("spans", []):
                spans[s["name"]] = (int(s["startTimeUnixNano"]), int(s["endTimeUnixNano"]), _hex(s["spanId"]),
                                    _hex(s.get("parentSpanId") or "") if s.get("parentSpanId") else None)  # fmt: skip
    if not all(h in spans for h in HOPS):
        return None
    return {h: (spans[h][1] - spans[h][0]) / 1e6 for h in HOPS}


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> Any:
    free = subprocess.run(["free", "-m"], capture_output=True, text=True, check=True).stdout.splitlines()[1].split()
    if int(free[6]) < 5000:
        pytest.skip(f"only {free[6]} MiB available; B1 needs about 5 GiB (rule 16)")
    try:
        httpx.get(f"{TEMPO}/ready", timeout=5).raise_for_status()
        traced = True
    except Exception:
        traced = False
    seed_dir = tmp_path_factory.mktemp("b1")
    t0 = time.monotonic()
    engine = live.live_engine("dev", MINUTES, intensity=10.0, flat_peak=True)
    seeds = live.write_policy_seed(engine, seed_dir)
    seed_s = time.monotonic() - t0
    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    procs: dict[str, subprocess.Popen[str]] = {}
    env = {**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"}
    if traced:
        env["PULSE_OTLP_ENDPOINT"] = OTLP
        os.environ["PULSE_OTLP_ENDPOINT"] = OTLP

    def start(rid: str) -> None:
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-b1-{rid}", "--instance",
             f"b1-{rid}", "--metrics-port", "9464"], cwd=ROOT, env=env, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True)  # fmt: skip
        harness.wait_group_ready(f"decision-b1-{rid}")  # model loaded, partitions assigned

    try:
        pipe = pipelines.run_until_enriched(
            seed_dir, window_job=True, cancel=False, before_replay=start,
            job_args=("--otlp-endpoint", OTLP) if traced else (),
            produce=lambda: live.produce(engine, speed=1.0, traced=traced),
        )  # fmt: skip
    finally:
        os.environ.pop("PULSE_OTLP_ENDPOINT", None)
    enriched = harness.end_offsets("preauth.enriched")
    deadline = time.monotonic() + 600
    while True:
        with psycopg.connect(dsn, autocommit=True) as c:
            got = int(c.execute("SELECT count(*) FROM decisions WHERE decision_version = 0").fetchone()[0])  # type: ignore[index]
        if got >= enriched or time.monotonic() > deadline:
            break
        time.sleep(3)
    time.sleep(5)
    harness.Flink().cancel_all()
    decide = procs["decide"]
    decide.send_signal(signal.SIGTERM)
    try:
        decide.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        decide.kill()
    return {"pipe": pipe, "seeds": seeds, "seed_seconds": round(seed_s, 1), "traced": traced, "decided": got,
            "enriched": enriched}  # fmt: skip


def test_b1_p99_within_budget_at_10x_peak(run: dict[str, Any]) -> None:
    reg = RegistryClient(profile()["registry"]["url"])
    requests = harness.read_all(
        "preauth.requested", AvroSerde(reg, "preauth.requested", load_schema("preauth.requested")).deserialize
    )
    decisions = harness.read_all("decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)
    first: dict[str, int] = {}
    for r in sorted(requests, key=lambda r: r["_timestamp"]):
        first.setdefault(str(r["request_id"]), int(r["_timestamp"]))
    decided = {str(d["request_id"]): (int(d["_timestamp"]), d) for d in decisions if d["decision_version"] == 0}
    t_start = min(first.values())
    lat_all, lat_gated, rows = [], [], []
    for rid, t_req in first.items():
        if rid not in decided:
            continue
        t_dec, d = decided[rid]
        ms = float(t_dec - t_req)
        lat_all.append(ms)
        if t_req - t_start >= RAMP_S * 1000:
            lat_gated.append(ms)
        rows.append((t_req, ms, str(d["trace_id"])))
    undecided = len(first) - len(decided)
    # per-hop breakdown from sampled traces
    hop_samples: list[dict[str, float]] = []
    if run["traced"]:
        rng = random.Random(1)
        for _t, _ms, tid in rng.sample(rows, min(300, len(rows))):
            h = _trace_hops(tid)
            if h:
                hop_samples.append(h)
    # throughput per second (broker timestamps)
    produced = Counter((int(r["_timestamp"]) - t_start) // 1000 for r in requests)
    stays_report = run["pipe"]["replay"]
    dec_per_s = Counter((t - t_start) // 1000 for t, _d in decided.values())
    report = {
        "result": "PASS" if lat_gated and _pct(lat_gated, 99) < BUDGET_P99_MS and undecided == 0 else "FAIL",
        "budget_p99_ms": BUDGET_P99_MS, "minutes": MINUTES, "profile": "dev", "intensity": 10, "flat_peak": True,
        "requests": len(first), "decided": len(decided), "undecided": undecided,
        "latency_ms_after_ramp": {p: round(_pct(lat_gated, p), 1) for p in (50, 90, 95, 99, 99.9)} | {
            "max": max(lat_gated) if lat_gated else None, "count": len(lat_gated)},
        "latency_ms_all": {p: round(_pct(lat_all, p), 1) for p in (50, 99)} | {"count": len(lat_all)},
        "per_hop_ms_from_traces": {h: {p: round(_pct([s[h] for s in hop_samples], p), 1) for p in (50, 95, 99)}
                                   for h in HOPS} if hop_samples else None,
        "traces_sampled": len(hop_samples), "generator": {k: stays_report.get(k) for k in
                                                          ("sent", "rate_per_s", "behind_schedule_p99_ms",
                                                           "elapsed_s", "wall_seconds_including_warmup")},
        "seed_rows": run["seeds"], "seed_seconds": run["seed_seconds"],
        "requests_per_s_series": [produced.get(i, 0) for i in range(max(produced) + 1)] if produced else [],
        "decisions_per_s_series": [dec_per_s.get(i, 0) for i in range(max(dec_per_s) + 1)] if dec_per_s else [],
    }  # fmt: skip
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "b1-latency.json").write_text(json.dumps(report, indent=2) + "\n")
    _charts(lat_gated, hop_samples, stays_report, report)
    assert undecided == 0, f"{undecided} requests undecided"
    assert _pct(lat_gated, 99) < BUDGET_P99_MS, report["latency_ms_after_ramp"]


def _moving(xs: list[int], w: int = 10) -> list[float]:
    out, acc = [], 0.0
    for i, x in enumerate(xs):
        acc += x
        if i >= w:
            acc -= xs[i - w]
        out.append(acc / min(i + 1, w))
    return out


def _charts(lat: list[float], hops: list[dict[str, float]], gen: dict[str, Any], report: dict[str, Any]) -> None:
    from pulse.observability import charts as style

    p50, p99 = _pct(lat, 50), _pct(lat, 99)
    fig, ax = style.figure(
        "B1: request to decision latency at 10x the dev peak",
        f"{len(lat):,} requests after a {RAMP_S} s ramp, Tier A (4 cores); 10 ms bins",
    )
    top = int(max(lat)) + 10 if lat else 10
    ax.hist(lat, bins=list(range(0, top + 10, 10)), color=style.SERIES[0], edgecolor=style.SURFACE, linewidth=1)
    style.vreference(ax, p50, f"p50 {p50:.0f} ms", "--")
    style.vreference(ax, p99, f"p99 {p99:.0f} ms", "-")
    style.vreference(ax, BUDGET_P99_MS, "budget: p99 < 1,000 ms", ":")
    ax.set_xlim(0, BUDGET_P99_MS * 1.05)
    ax.set_xlabel("milliseconds, broker timestamp of the request to broker timestamp of its decision")
    ax.set_ylabel("requests")
    style.legend(ax, "upper right")
    style.save(fig, "b1-latency-histogram")
    if hops:
        fig, ax = style.figure(
            "B1: per-hop latency from traces", f"{len(hops)} sampled traces; each hop includes its wait in Kafka"
        )
        style.hbars(ax, HOPS, [("p50", [_pct([s[h] for s in hops], 50) for h in HOPS]),
                               ("p99", [_pct([s[h] for s in hops], 99) for h in HOPS])])  # fmt: skip
        ax.set_xlabel("milliseconds")
        style.legend_below(ax, ncol=2)
        style.save(fig, "b1-per-hop")
    req, dec = report["requests_per_s_series"], report["decisions_per_s_series"]
    if req:
        total = gen.get("rate_per_s") or 0
        fig, ax = style.figure(
            "B1: requests and decisions per second (10 s moving average)",
            f"broker timestamps; all topics together carried {total:,.0f} msg/s",
        )
        style.line(ax, list(range(len(req))), _moving(req), slot=0, label="requests (preauth.requested)")
        style.line(ax, list(range(len(dec))), _moving(dec), slot=1, label="decisions (decisions, version 0)")
        ax.set_ylim(0, max(*_moving(req), *_moving(dec)) * 1.3)
        ax.set_xlabel("seconds into the window")
        ax.set_ylabel("per second")
        style.legend_below(ax, ncol=2)
        style.save(fig, "b1-throughput")
