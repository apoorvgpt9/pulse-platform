"""B7: explain any decision (PLAN.md §1.1), plus the Phase 9 real-time analytics it reads from.

One Tier A run over two simulated days: the live pipeline decides every request, reviewers act on some pending
cases through the review API, and the SLA timer job acts on the rest. ClickHouse consumes ``decisions``,
``stay.events`` and the preauth topics straight from Kafka. Then decisions are picked at random from
"yesterday" (the first simulated day), and each explanation must show:

- the input event offsets (and the records at those offsets really are this request's),
- the feature vector with feature versions, the rules that fired, the score, the model version and hash,
  and the top SHAP contributions,
- the human reviewer actions for pended cases,
- the latency per hop and a trace link,
- and a reproduction: re-scoring the logged vector with the logged model gives the logged score bit for bit.

The analytics are checked for exactness (ClickHouse rows = Kafka records, after FINAL) and their turnaround,
rates and hospital scorecards are written to ``docs/_generated/b7/`` with charts.
"""

from __future__ import annotations

import json
import os
import random
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
import uvicorn
from confluent_kafka import Consumer, TopicPartition

from pulse.analytics import store as analytics
from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import rules as rules_mod
from pulse.decision import store as dstore
from pulse.features import definitions
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness, pipelines
from pulse.review.api import create_app
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.acceptance, pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "b7"
SLA_JAR = ROOT / "flink" / "jobs" / "sla-timers" / "build" / "libs" / "sla-timers-0.1.0.jar"
DAYS = 2
SAMPLE = 30
DAY_MS = 86_400_000


def _db(sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    with psycopg.connect(profile()["postgres"]["pulse_dsn"], autocommit=True) as conn:
        return list(conn.execute(sql, params).fetchall())  # trusted: the test's own SQL


def _wait(what: str, check: Any, timeout_s: float = 300, every_s: float = 2) -> Any:
    t0 = time.monotonic()
    while True:
        got = check()
        if got:
            return got
        assert time.monotonic() - t0 < timeout_s, f"timed out waiting for {what}"
        time.sleep(every_s)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _record_at(topic: str, partition: int, offset: int) -> bytes | None:
    c = Consumer({"bootstrap.servers": profile()["kafka"]["bootstrap"], "group.id": f"b7-probe-{time.monotonic_ns()}",
                  "enable.auto.commit": False, "isolation.level": "read_committed"})  # fmt: skip
    try:
        c.assign([TopicPartition(topic, partition, offset)])
        for _ in range(20):
            m = c.poll(1.0)
            if m is not None and m.error() is None:
                return m.value() if m.offset() == offset else None
        return None
    finally:
        c.close()


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> Any:
    if not SLA_JAR.exists():
        pytest.skip(f"{SLA_JAR} missing (cd flink && ./gradlew :jobs:sla-timers:shadowJar)")
    ch = analytics.ClickHouse()
    try:
        ch.execute("SELECT 1")
    except Exception as e:
        pytest.skip(f"ClickHouse not running ({e}); `process-compose process start clickhouse`")
    data = tmp_path_factory.mktemp("b7")
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 40.0})
    generate_files(Engine(World(p, p.seed_default + 70, ANCHOR_MS), Window(0, DAYS, warm_days=10)), data)
    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    procs: dict[str, subprocess.Popen[str]] = {}
    group_prefix: dict[str, str] = {}

    def start(rid: str) -> None:
        analytics.reset(ch)
        group_prefix["p"] = f"clickhouse-b7-{rid}-"
        analytics.init(ch, group_prefix["p"])  # consumes from the start of each (freshly reset) topic
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-b7-{rid}", "--instance",
             f"b7-{rid}"], cwd=ROOT, env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)  # fmt: skip
        harness.wait_group_ready(f"decision-b7-{rid}")  # model loaded, partitions assigned

    t0 = time.monotonic()
    pipe = pipelines.run_until_enriched(data, speed=1200.0, cancel=True, before_replay=start)
    enriched = harness.end_offsets("preauth.enriched")
    _wait("every request decided",
          lambda: _db("SELECT count(*) FROM decisions WHERE decision_version = 0")[0][0] >= enriched, 600)  # fmt: skip
    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(create_app(relay=True), host="127.0.0.1", port=port, log_level="warning"))
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    _wait("the API", lambda: server.started, 60, 0.2)
    url = f"http://127.0.0.1:{port}"

    # reviewers decide every third open case; the SLA timers (compressed) act on the rest
    rng = random.Random(7)
    opened = [(str(r[0]), int(r[1])) for r in _db("SELECT request_id, version FROM review_cases ORDER BY request_id")]
    reviewed = 0
    with httpx.Client(timeout=30) as c:
        for i, (rid_, version) in enumerate(opened):
            if i % 3 == 0:
                r = c.post(f"{url}/api/cases/{rid_}/actions", json={
                    "reviewer_id": f"reviewer-{rng.randint(1, 4)}", "action": rng.choice(["APPROVE", "REJECT"]),
                    "expected_version": version})  # fmt: skip
                assert r.status_code == 200, r.text
                reviewed += 1
    rules = rules_mod.load()
    deadline_s = rules.sla_deadline_minutes["INITIAL"] * 60
    flink = harness.Flink()
    job = flink.submit("sla-timers", "io.pulse.flink.sla.SlaTimerJob", [
        "--start-from", "earliest", "--checkpoint-ms", "2000", "--parallelism", "2",
        "--group", f"flink-sla-{pipe['rid']}", "--tx-prefix", f"sla-b7-{pipe['rid']}",
        "--escalate-before-seconds", str(deadline_s - 20), "--act-before-seconds", str(deadline_s - 40),
        "--auto-approve-max-score", str(rules.auto_approve_max_score),
    ])  # fmt: skip
    flink.wait_running(job)

    def settled() -> bool:
        open_cashless = _db("SELECT count(*) FROM review_cases WHERE status = 'OPEN'"
                            " AND request_type IN ('INITIAL', 'ENHANCEMENT')")[0][0]  # fmt: skip
        decided = _db("SELECT count(*) FROM review_cases WHERE status = 'DECIDED'")[0][0]
        finals = _db("SELECT count(*) FROM decisions WHERE decision_version = 1")[0][0]
        return int(open_cashless) == 0 and int(finals) == int(decided)

    _wait("reviewers and timers to settle the cases", settled, 420)
    total = _db("SELECT count(*) FROM decisions")[0][0]

    def caught_up() -> bool:
        return int(ch.rows("SELECT count() AS n FROM pulse.decisions FINAL")[0]["n"]) >= int(total)

    _wait("ClickHouse to catch up with the decisions", caught_up, 300)
    yield {"rid": pipe["rid"], "url": url, "ch": ch, "data": data, "reviewed": reviewed,
           "opened": len(opened), "seconds": round(time.monotonic() - t0, 1)}  # fmt: skip
    server.should_exit = True
    th.join(timeout=20)
    flink.cancel_all()
    procs["decide"].send_signal(signal.SIGTERM)
    try:
        procs["decide"].communicate(timeout=60)
    except subprocess.TimeoutExpired:
        procs["decide"].kill()
    ch.close()


def _check(e: dict[str, Any], feature_names: list[str], requested: AvroSerde, enriched: AvroSerde) -> list[str]:
    """Every B7 requirement for one explanation; returns the failures (empty = complete)."""
    bad: list[str] = []
    rid = e["request_id"]
    rq = e["inputs"]["preauth.requested"]
    raw = _record_at("preauth.requested", int(rq["partition"]), int(rq["offset"]))
    if raw is None or requested.deserialize(raw)["request_id"] != rid:
        bad.append("preauth.requested offset does not hold this request")
    en = e["inputs"]["preauth.enriched"]
    raw = _record_at("preauth.enriched", int(en["partition"]), int(en["offset"]))
    if raw is None or enriched.deserialize(raw)["request_id"] != rid:
        bad.append("preauth.enriched offset does not hold this request")
    vec = e["features"]["vector"]
    if [f["name"] for f in vec] != feature_names or any("version" not in f for f in vec):
        bad.append("feature vector incomplete or without versions")
    if not e["rules"]["fired"]:
        bad.append("no rules recorded")
    m = e["model"]
    if m is not None:
        if not (m["version"] and m["sha256"] and len(m["shap_top"]) > 0 and m["score"] is not None):
            bad.append("model version, hash, score or SHAP missing")
        rep = e["reproduction"]
        if not (rep["bit_identical"] and rep["model_sha256_matches"] and rep["shap_top_identical"]):
            bad.append(f"reproduction failed: {rep}")
    first = e["decisions"][0]
    if first["outcome"] == "PEND":
        # the review case is always shown; a case still waiting (e.g. a discharge request before its 180-minute
        # deadline) has no actions yet, which is the true answer. A final decision made by a reviewer or the SLA
        # timer must show the action that applied.
        review = e["review"]
        if review is None:
            bad.append("pended without its review case")
        elif e["final"] is not None and e["final"]["version"] == 1:
            applied = [a for a in review["actions"] if a["result"] == "APPLIED"]
            if not applied or review["case"]["winning_action_id"] not in {a["action_id"] for a in applied}:
                bad.append("final decision without its winning action")
    hops = e["latency"]["hops"]
    names = {h["hop"] for h in hops}
    wanted = ("temporal policy join (Flink)", "request features (Flink)", "rules + model (decision service)",
              "Kafka transaction commit")  # fmt: skip
    bad.extend(f"hop missing: {w}" for w in wanted if w not in names)
    if any(h["ms"] < 0 for h in hops):
        bad.append(f"negative hop: {hops}")
    if e["trace_id"] not in e["trace_link"]:
        bad.append("trace link does not name the trace")
    return bad


def test_b7_explain_random_decisions_from_yesterday(run: dict[str, Any]) -> None:
    reg = RegistryClient(profile()["registry"]["url"])
    requested = AvroSerde(reg, "preauth.requested", load_schema("preauth.requested"))
    enriched = AvroSerde(reg, "preauth.enriched", load_schema("preauth.enriched"))
    names = [f.name for f in definitions.load().features]
    serde = AvroSerde(reg, "decisions", load_schema("decisions"))
    rows = _db("SELECT request_id, record FROM decisions WHERE decision_version = 0")
    events = {str(r[0]): int(serde.deserialize(bytes(r[1]))["request_event_time"]) for r in rows}
    # the run covers simulated days 0 and 1 from the anchor; "yesterday" is day 0
    yesterday = sorted(rid for rid, t in events.items() if (t - ANCHOR_MS) // DAY_MS == 0)
    assert len(yesterday) > SAMPLE, len(yesterday)
    pended = sorted(str(r[0]) for r in _db("SELECT request_id FROM review_cases"))
    rng = random.Random(20261130)
    sample = rng.sample(yesterday, SAMPLE - 6) + rng.sample([p for p in pended if p in set(yesterday)], 6)
    explained: list[dict[str, Any]] = []
    failures: dict[str, list[str]] = {}
    with httpx.Client(timeout=60) as c:
        for rid in sample:
            r = c.get(f"{run['url']}/api/explain/{rid}")
            assert r.status_code == 200, r.text
            e = r.json()
            bad = _check(e, names, requested, enriched)
            if bad:
                failures[rid] = bad
            explained.append(e)
    cli = subprocess.run([sys.executable, "-m", "pulse.cli", "explain", sample[0]], capture_output=True, text=True,
                         cwd=ROOT, timeout=300)  # fmt: skip
    assert cli.returncode == 0, cli.stderr[-2000:]
    assert json.loads(cli.stdout)["decisions"] == explained[0]["decisions"]
    GENERATED.mkdir(parents=True, exist_ok=True)
    pend_example = next(e for e in explained if e["decisions"][0]["outcome"] == "PEND")
    # the committed example elides the member's pseudonymous token (an HMAC; secret scanners flag its entropy)
    pend_example["request"]["member_token"] = "<member token elided in the committed example>"
    (GENERATED / "explanation-example.json").write_text(json.dumps(pend_example, indent=2, default=str) + "\n")
    hop_ms: dict[str, list[int]] = {}
    for e in explained:
        for h in e["latency"]["hops"]:
            hop_ms.setdefault(h["hop"], []).append(int(h["ms"]))
    report = {
        "result": "PASS" if not failures else "FAIL", "sampled": len(sample), "from_yesterday": len(yesterday),
        "pended_in_sample": sum(1 for e in explained if e["decisions"][0]["outcome"] == "PEND"),
        "pended_with_actions": sum(1 for e in explained if e["review"] and e["review"]["actions"]),
        "pended_still_open": sum(1 for e in explained if e["review"] and e["review"]["case"]["status"] == "OPEN"),
        "with_model": sum(1 for e in explained if e["model"] is not None),
        "reproduced_bit_identical": sum(1 for e in explained if e["reproduction"].get("bit_identical")),
        "final_by": dict(Counter((e["final"] or {}).get("decided_by", "none") for e in explained)),
        "hop_ms_median": {k: sorted(v)[len(v) // 2] for k, v in hop_ms.items()},
        "failures": failures, "run_seconds": run["seconds"],
    }  # fmt: skip
    (GENERATED / "b7-explain.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    assert not failures, failures


def test_analytics_are_exact_and_answer_the_questions(run: dict[str, Any]) -> None:
    ch: analytics.ClickHouse = run["ch"]
    pg = {"decisions": int(_db("SELECT count(*) FROM decisions")[0][0])}
    got = {
        "decisions": int(ch.rows("SELECT count() AS n FROM pulse.decisions FINAL")[0]["n"]),
        "stay.events": int(ch.rows("SELECT count() AS n FROM pulse.stay_events FINAL")[0]["n"]),
        "errors": int(ch.rows("SELECT count() AS n FROM pulse.kafka_errors")[0]["n"]),
    }
    kafka_stay = harness.end_offsets("stay.events")
    assert got["decisions"] == pg["decisions"], (got, pg)
    assert got["stay.events"] == kafka_stay, (got, kafka_stay)
    assert got["errors"] == 0
    turnaround = analytics.turnaround(ch)
    rates = analytics.rates(ch)
    cards = analytics.scorecards(ch, 15)
    assert turnaround and rates and cards
    hops = ch.rows("SELECT topic, count() AS n FROM pulse.hops FINAL GROUP BY topic ORDER BY topic")
    assert {h["topic"] for h in hops} >= {"preauth.requested", "preauth.validated", "preauth.enriched", "decisions"}
    report = {"rows": got, "postgres_decisions": pg["decisions"], "kafka_stay_events": kafka_stay,
              "turnaround_by_type": turnaround, "rates_by_day": rates, "hospital_scorecards_top15": cards,
              "hops_rows": hops, "reviewed_by_humans": run["reviewed"], "cases_opened": run["opened"]}  # fmt: skip
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "analytics.json").write_text(json.dumps(report, indent=2, sort_keys=True, default=str) + "\n")
    from pulse.analytics import charts

    charts.draw(ch, GENERATED)
