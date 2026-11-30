"""The `stress` ramp (PLAN.md §4.4, Phase 13): raise the input rate step by step until the platform breaks.

One live window of the `dev` world at B1's intensity (10x the peak hour, flat) is replayed with a piecewise pace:
for STEP_S seconds each, at 1x, 2x, 3x, 4x, 6x and 8x that rate (10x to 80x the dev peak, ~1,170 to ~9,300
messages a second). The whole decision path runs as in B1 (temporal join, request and window features, the
decision service). Per step: the offered and achieved input rate, the generator's lateness (is the *harness*
the limit?), and the end-to-end latency from a request's broker timestamp to its decision's.

The knee is the first step whose p99 breaks the B1 budget (1,000 ms) or whose achieved input falls below 90% of
the offered rate; the result records which limit was hit first. Evidence: docs/_generated/stress/stress-knee.json
and the chart stress-throughput-vs-latency.png.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import store as dstore
from pulse.generator.engine import Engine
from pulse.replay import harness, live, pipelines

pytestmark = [pytest.mark.integration, pytest.mark.slow, pytest.mark.load, pytest.mark.timeout(3600)]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "stress"
STEPS = (1.0, 2.0, 3.0, 4.0, 6.0, 8.0)  # multiples of B1's rate (10x the dev peak)
STEP_S = float(os.environ.get("PULSE_STRESS_STEP_S", "90"))
BUDGET_P99_MS = 1000.0
SETTLE_S = 15.0  # the first seconds of each step are reported but not used for its percentiles


def _pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, max(0, round(p / 100 * (len(xs) - 1))))] if xs else float("nan")


def _ramped(messages: Iterator[Any], origin_ms: int) -> Iterator[Any]:
    """Re-time deliveries so that a speed-1.0 replay follows the ramp: during step k, wall time advances by
    1/STEPS[k] of event time. Event times inside the payloads are untouched (only the delivery pace changes)."""
    bounds: list[tuple[float, float, float]] = []  # (event offset where the step starts, wall offset, speed)
    ev, wall = 0.0, 0.0
    for s in STEPS:
        bounds.append((ev, wall, s))
        ev += STEP_S * 1000 * s
        wall += STEP_S * 1000
    for m in messages:
        off = m.deliver_at - origin_ms
        if off >= ev:  # past the last step
            return
        e0, w0, s = next(b for b in reversed(bounds) if off >= b[0])
        yield dataclasses.replace(m, deliver_at=origin_ms + int(w0 + (off - e0) / s))


def _produce_ramp(engine: Engine) -> dict[str, Any]:
    from confluent_kafka import Producer

    from pulse.generator.sinks import KafkaSink

    cfg = profile()
    reg = RegistryClient(cfg["registry"]["url"])
    sers = {s: AvroSerde(reg, s, load_schema(s)).serialize for s in live.STREAMS}
    producer = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap"], "acks": "all", "enable.idempotence": True,
                         "linger.ms": 5, "compression.type": "lz4", "client.id": "pulse-stress"})  # fmt: skip
    sink = KafkaSink(producer, sers)
    t0 = time.time()
    result = asyncio.run(sink.run(_ramped(engine.messages(), engine.start_ms), 1.0, origin_ms=engine.start_ms,
                                  rebase=True))  # fmt: skip
    result["wall_start_epoch_s"] = t0
    return result


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> Any:
    free = subprocess.run(["free", "-m"], capture_output=True, text=True, check=True).stdout.splitlines()[1].split()
    if int(free[6]) < 5000:
        pytest.skip(f"only {free[6]} MiB available; the stress ramp needs about 5 GiB (rule 16)")
    seed_dir = tmp_path_factory.mktemp("stress")
    engine = live.live_engine("dev", STEP_S * sum(STEPS) / 60.0, intensity=10.0, flat_peak=True)
    seeds = live.write_policy_seed(engine, seed_dir)
    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    procs: dict[str, subprocess.Popen[str]] = {}

    def start(rid: str) -> None:
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-stress-{rid}", "--instance",
             f"stress-{rid}"], cwd=ROOT, env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)  # fmt: skip
        harness.wait_group_ready(f"decision-stress-{rid}")

    pipe = pipelines.run_until_enriched(seed_dir, window_job=True, cancel=False, before_replay=start,
                                        produce=lambda: _produce_ramp(engine))  # fmt: skip
    enriched = harness.end_offsets("preauth.enriched")
    deadline = time.monotonic() + 900  # an overloaded last step leaves a backlog: let it drain
    got = 0
    while time.monotonic() < deadline:
        with psycopg.connect(dsn, autocommit=True) as c:
            got = int(c.execute("SELECT count(*) FROM decisions WHERE decision_version = 0").fetchone()[0])  # type: ignore[index]
        if got >= enriched:
            break
        time.sleep(3)
    harness.Flink().cancel_all()
    decide = procs["decide"]
    decide.send_signal(signal.SIGTERM)
    try:
        decide.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        decide.kill()
    return {"pipe": pipe, "seeds": seeds, "decided": got, "enriched": enriched}


def test_stress_ramp_finds_the_knee(run: dict[str, Any]) -> None:
    reg = RegistryClient(profile()["registry"]["url"])
    req_serde = AvroSerde(reg, "preauth.requested", load_schema("preauth.requested"))
    requests = harness.read_all("preauth.requested", req_serde.deserialize)
    decisions = harness.read_all("decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)
    first: dict[str, int] = {}
    for r in sorted(requests, key=lambda r: r["_timestamp"]):
        first.setdefault(str(r["request_id"]), int(r["_timestamp"]))
    decided = {str(d["request_id"]): int(d["_timestamp"]) for d in decisions if d["decision_version"] == 0}
    replay = run["pipe"]["replay"]
    timeline = replay["timeline_per_second"]
    t_start = min(first.values())  # the first request's broker time ~ the ramp's wall start
    steps = []
    for k, mult in enumerate(STEPS):
        lo, hi = k * STEP_S, (k + 1) * STEP_S
        lat = [float(decided[rid] - t) for rid, t in first.items()
               if rid in decided and lo + SETTLE_S <= (t - t_start) / 1000 < hi]  # fmt: skip
        in_step = [rid for rid, t in first.items() if lo <= (t - t_start) / 1000 < hi]
        secs = timeline[int(lo) : int(hi)]
        achieved = sum(secs) / max(len(secs), 1)
        steps.append({
            "multiple_of_b1": mult, "x_dev_peak": round(10 * mult), "offered_msgs_per_s": None,
            "achieved_msgs_per_s": round(achieved, 1), "requests": len(in_step),
            "undecided": sum(1 for rid in in_step if rid not in decided),
            "latency_ms": {"p50": round(_pct(lat, 50), 1), "p95": round(_pct(lat, 95), 1),
                           "p99": round(_pct(lat, 99), 1), "count": len(lat)},
        })  # fmt: skip
    base = steps[0]["achieved_msgs_per_s"]  # step 1 runs B1's rate, which B1 showed the harness sustains
    knee = None
    for s in steps:
        s["offered_msgs_per_s"] = round(base * s["multiple_of_b1"], 1)
        s["input_kept_up"] = s["achieved_msgs_per_s"] >= 0.9 * s["offered_msgs_per_s"]
        s["within_budget"] = s["latency_ms"]["p99"] < BUDGET_P99_MS
        if knee is None and not (s["input_kept_up"] and s["within_budget"]):
            knee = s
    report = {
        "steps": steps, "step_seconds": STEP_S, "budget_p99_ms": BUDGET_P99_MS, "settle_seconds": SETTLE_S,
        "knee": None if knee is None else {
            "x_dev_peak": knee["x_dev_peak"],
            "limit": "latency budget" if knee["input_kept_up"] else "input rate (generator or broker)",
            "last_good_x_dev_peak": next((s["x_dev_peak"] for s in reversed(steps)
                                          if s["input_kept_up"] and s["within_budget"]
                                          and s["x_dev_peak"] < knee["x_dev_peak"]), None)},
        "generator": {k: replay.get(k) for k in ("sent", "rate_per_s", "behind_schedule_p99_ms",
                                                 "behind_schedule_count", "elapsed_s")},
        "decided": run["decided"], "enriched": run["enriched"], "seed_rows": run["seeds"],
        "machine": "4 vCPU / 16 GB (docs/environment.md), Tier A, everything on one host",
    }  # fmt: skip
    report["result"] = "KNEE FOUND" if knee is not None else "NO KNEE UP TO 80x"
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "stress-knee.json").write_text(json.dumps(report, indent=2) + "\n")
    _chart(steps, knee)
    assert steps[0]["within_budget"], "the first step (B1's rate) should be within budget"


def _chart(steps: list[dict[str, Any]], knee: dict[str, Any] | None) -> None:
    from pulse.observability import charts as style

    fig, ax = style.figure(
        "Stress ramp: input throughput vs end-to-end latency (Tier A)",
        "one point per 90 s step, 10x to 80x the dev peak; latency from request to decision, broker timestamps",
    )
    xs = [s["achieved_msgs_per_s"] for s in steps]
    style.line(ax, xs, [s["latency_ms"]["p99"] for s in steps], slot=0, label="p99")
    style.line(ax, xs, [s["latency_ms"]["p50"] for s in steps], slot=1, label="p50")
    for s in steps:
        ax.plot([s["achieved_msgs_per_s"]], [s["latency_ms"]["p99"]], "o", color=style.SERIES[0], markersize=8,
                markeredgecolor=style.SURFACE, markeredgewidth=2)  # fmt: skip
        ax.annotate(f"{s['x_dev_peak']}x", (s["achieved_msgs_per_s"], s["latency_ms"]["p99"]), xytext=(4, 6),
                    textcoords="offset points", fontsize=8, color=style.INK)  # fmt: skip
    style.reference(ax, BUDGET_P99_MS, "p99 budget (1,000 ms)")
    if knee is not None:
        style.vreference(ax, knee["achieved_msgs_per_s"], f"knee ({knee['x_dev_peak']}x dev peak)", "--")
    ax.set_yscale("log")
    ax.set_xlabel("achieved input, messages per second (all streams)")
    ax.set_ylabel("latency, ms (log scale)")
    style.legend(ax, loc="upper left")
    style.save(fig, "stress-throughput-vs-latency")
