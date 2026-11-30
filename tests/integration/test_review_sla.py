"""Phase 8 DoD at Tier A: the review queue and the SLA timers, end to end (real Kafka, Flink and Postgres).

1. **Two reviewers race** on the same cases: for each case exactly one action applies (200) and the other gets a
   409 naming the winner. The decision service then makes exactly one final decision per case, the winner's.
2. **The SLA timer job** (Flink, processing-time timers on the recorded deadlines) starts after the race and reads
   ``decisions`` from the beginning, so every timer is overdue and fires at once (a restart or replay computes
   the same deadlines). The offsets are compressed here (escalate 30 s and act 60 s after the request); the
   40- and 55-minute schedule is tested with the harness's fake clock (``SlaFunctionTest``). Unreviewed cases are
   escalated, then auto-approved with a flag, or handed to a supervisor if the model flagged them. For reviewed
   cases the timer actions lose: never a second final decision.
3. **A reviewer who acts after the timer** gets a 409 naming the SLA timer, and a supervisor decides a handed-off
   case at its new version.

S1 holds throughout: at most one final decision per request, in Postgres and in the decisions topic.
"""

from __future__ import annotations

import json
import os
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

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import rules as rules_mod
from pulse.decision import store as dstore
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness, pipelines
from pulse.review.api import create_app
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "phase8"
SLA_JAR = ROOT / "flink" / "jobs" / "sla-timers" / "build" / "libs" / "sla-timers-0.1.0.jar"
RACED = 40
ESCALATE_AFTER_S, ACT_AFTER_S = 30, 60  # after the request (60-minute SLA): compressed for the test
EVIDENCE: dict[str, Any] = {}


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


@pytest.fixture(scope="module")
def env(tmp_path_factory: pytest.TempPathFactory) -> Any:
    if not SLA_JAR.exists():
        pytest.skip(f"{SLA_JAR} missing (cd flink && ./gradlew :jobs:sla-timers:shadowJar)")
    data = tmp_path_factory.mktemp("phase8")
    p = load_profile("fast").model_copy(update={"stay_events_per_day": 1.0})
    generate_files(Engine(World(p, p.seed_default + 50, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    procs: dict[str, subprocess.Popen[str]] = {}

    def start_decisions(rid: str) -> None:
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-p8-{rid}", "--instance",
             f"p8-{rid}"], cwd=ROOT, env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)  # fmt: skip

    pipe = pipelines.run_until_enriched(data, speed=1200.0, cancel=True, before_replay=start_decisions)
    enriched = harness.end_offsets("preauth.enriched")
    _wait("every request decided",
          lambda: _db("SELECT count(*) FROM decisions WHERE decision_version = 0")[0][0] >= enriched, 600)  # fmt: skip
    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(create_app(relay=True), host="127.0.0.1", port=port, log_level="warning"))
    th = threading.Thread(target=server.run, daemon=True)
    th.start()
    _wait("the review API", lambda: server.started, 60, 0.2)
    yield {"rid": pipe["rid"], "url": f"http://127.0.0.1:{port}", "enriched": enriched}
    server.should_exit = True
    th.join(timeout=20)
    harness.Flink().cancel_all()
    decide = procs["decide"]
    decide.send_signal(signal.SIGTERM)
    try:
        decide.communicate(timeout=60)
    except subprocess.TimeoutExpired:
        decide.kill()
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "review-sla.json").write_text(json.dumps(EVIDENCE, indent=2, sort_keys=True) + "\n")


def _cases(status: str = "OPEN", request_type: str | None = None) -> list[tuple[str, int]]:
    sql = "SELECT request_id, version FROM review_cases WHERE status = %s"
    params: tuple[Any, ...] = (status,)
    if request_type:
        sql += " AND request_type = %s"
        params = (status, request_type)
    return [(str(r[0]), int(r[1])) for r in _db(sql + " ORDER BY request_id", params)]


def _post(client: httpx.Client, url: str, rid: str, reviewer: str, action: str, version: int) -> httpx.Response:
    return client.post(f"{url}/api/cases/{rid}/actions",
                       json={"reviewer_id": reviewer, "action": action, "expected_version": version})  # fmt: skip


def _finals() -> dict[str, list[tuple[str, str, list[str]]]]:
    out: dict[str, list[tuple[str, str, list[str]]]] = {}
    for rid, by, outcome, flags in _db(
        "SELECT request_id, decided_by, outcome, coalesce(explanation->'flags', '[]'::jsonb) FROM decisions"
        " WHERE is_final"
    ):
        out.setdefault(str(rid), []).append((str(by), str(outcome), list(flags)))
    return out


def test_two_reviewers_race_and_exactly_one_wins(env: dict[str, Any]) -> None:
    cases = [c for c in _cases() if c[1] == 0][:RACED]
    assert len(cases) == RACED, f"only {len(cases)} open cases; the generated day should pend more"
    results: dict[str, dict[str, httpx.Response]] = {}
    for rid, version in cases:
        barrier = threading.Barrier(2)
        got: dict[str, httpx.Response] = {}

        def act(reviewer: str, action: str, rid: str = rid, version: int = version,
                got: dict[str, httpx.Response] = got, barrier: threading.Barrier = barrier) -> None:  # fmt: skip
            with httpx.Client(timeout=30) as c:
                barrier.wait()
                got[reviewer] = _post(c, env["url"], rid, reviewer, action, version)

        threads = [threading.Thread(target=act, args=("reviewer-a", "APPROVE")),
                   threading.Thread(target=act, args=("reviewer-b", "REJECT"))]  # fmt: skip
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        results[rid] = got
    winners: dict[str, tuple[str, str]] = {}
    for rid, got in results.items():
        codes = sorted(r.status_code for r in got.values())
        assert codes == [200, 409], f"{rid}: {codes} {[r.text for r in got.values()]}"
        win = next(k for k, r in got.items() if r.status_code == 200)
        lose = next(k for k, r in got.items() if r.status_code == 409)
        body = got[lose].json()
        assert body["actor"] == win and body["decided_by"] == "REVIEWER" and body["status"] == "DECIDED", body
        winners[rid] = (win, "APPROVE" if win == "reviewer-a" else "REJECT")
    # an HTTP retry of the winning action returns the first result instead of a conflict
    rid0, (win0, act0) = next(iter(winners.items()))
    with httpx.Client(timeout=30) as c:
        again = _post(c, env["url"], rid0, win0, act0, 0)
    assert again.status_code == 200 and again.json()["replayed"] is True, again.text

    # the relay publishes the winning actions; the decision service makes the final decisions
    def all_final() -> bool:
        f = _finals()
        return all(rid in f for rid in winners)

    _wait("final decisions for the raced cases", all_final, 180)
    finals = _finals()
    for rid, (_win, action) in winners.items():
        assert len(finals[rid]) == 1, finals[rid]
        by, outcome, _flags = finals[rid][0]
        assert (by, outcome) == ("REVIEWER", action), (rid, finals[rid])
    rows = _db("SELECT request_id, explanation->'resolution'->>'reviewer_id' FROM decisions"
               " WHERE decision_version = 1 AND request_id = ANY(%s)", ([r for r, _ in cases],))  # fmt: skip
    assert {str(r): str(w) for r, w in rows} == {rid: w for rid, (w, _a) in winners.items()}
    EVIDENCE["race"] = {
        "cases": RACED, "applied": RACED, "conflicts": RACED,
        "wins": dict(Counter(w for w, _a in winners.values())),
        "final_decisions_by_reviewer": sum(1 for rid in winners if finals[rid][0][0] == "REVIEWER"),
        "retry_replayed": True,
    }  # fmt: skip


def test_sla_timers_escalate_then_act_and_lose_to_reviewers(env: dict[str, Any]) -> None:
    rules = rules_mod.load()
    reviewed = {rid for rid, _v in _cases("DECIDED")}
    # a reviewer hands one case to a supervisor before the timers start: the timer's act must not touch it
    handed = next(rid for rid, v in _cases("OPEN", "INITIAL") if v == 0)
    with httpx.Client(timeout=30) as c:
        r = _post(c, env["url"], handed, "reviewer-c", "ESCALATE", 0)
    assert r.status_code == 200 and r.json()["status"] == "SUPERVISOR", r.text
    open_before = {rid for rid, _v in _cases("OPEN")}
    timed = {str(r[0]) for r in _db("SELECT request_id FROM review_cases WHERE status = 'OPEN'"
                                    " AND request_type IN ('INITIAL', 'ENHANCEMENT')")}  # fmt: skip
    discharge = open_before - timed
    assert timed, "no open cashless cases left for the timers"

    deadline_s = rules.sla_deadline_minutes["INITIAL"] * 60
    flink = harness.Flink()
    job = flink.submit("sla-timers", "io.pulse.flink.sla.SlaTimerJob", [
        "--start-from", "earliest", "--checkpoint-ms", "2000", "--parallelism", "2",
        "--group", f"flink-sla-{env['rid']}", "--tx-prefix", f"sla-{env['rid']}",
        "--escalate-before-seconds", str(deadline_s - ESCALATE_AFTER_S),
        "--act-before-seconds", str(deadline_s - ACT_AFTER_S),
        "--auto-approve-max-score", str(rules.auto_approve_max_score),
    ])  # fmt: skip
    flink.wait_running(job)
    t0 = time.monotonic()

    def resolved() -> bool:
        left = _db("SELECT count(*) FROM review_cases WHERE status = 'OPEN' AND request_id = ANY(%s)",
                   (sorted(timed),))[0][0]  # fmt: skip
        return int(left) == 0

    _wait("the timers to act on every open cashless case", resolved, 300)
    seconds_to_resolve = round(time.monotonic() - t0, 1)
    rows = _db("SELECT request_id, status, decided_by, high_risk, escalated_at IS NOT NULL FROM review_cases")
    by_id = {str(r[0]): r for r in rows}
    auto = [rid for rid in timed if by_id[rid][1] == "DECIDED"]
    supervisor = [rid for rid in timed if by_id[rid][1] == "SUPERVISOR"]
    assert set(auto) | set(supervisor) == timed
    assert all(by_id[rid][4] for rid in timed), "every timed case is escalated first"
    assert all(by_id[rid][2] == "SLA_TIMER" and not by_id[rid][3] for rid in auto), "never auto-approve high risk"
    assert all(by_id[rid][3] for rid in supervisor), "only high-risk cases go to a supervisor"
    assert by_id[handed][1] == "SUPERVISOR" and by_id[handed][2] is None, "the reviewer's hand-off stands"
    assert all(by_id[rid][1] == "OPEN" and not by_id[rid][4] for rid in discharge), "discharge: 180-minute SLA"

    def auto_final() -> bool:
        f = _finals()
        return all(rid in f for rid in auto)

    _wait("final decisions for the auto-approved cases", auto_final, 120)
    finals = _finals()
    for rid in auto:
        assert finals[rid] == [("SLA_TIMER", "APPROVE", ["SLA_AUTO_APPROVED"])], finals[rid]
    for rid in reviewed:  # the timers lost to every reviewer
        assert len(finals[rid]) == 1 and finals[rid][0][0] == "REVIEWER", finals[rid]
    sla_on_reviewed = Counter(
        str(r[0])
        for r in _db(
            "SELECT result FROM review_actions WHERE source = 'SLA_TIMER' AND request_id = ANY(%s)", (sorted(reviewed),)
        )
    )
    assert set(sla_on_reviewed) <= {"CONFLICT"}, sla_on_reviewed

    # timers never fire early: fired_at >= the scheduled point computed from the recorded deadline
    reg = RegistryClient(profile()["registry"]["url"])
    actions = harness.read_all("sla.actions", AvroSerde(reg, "sla.actions", load_schema("sla.actions")).deserialize)
    early = [a for a in actions if a["fired_at"] < a["deadline"] - (deadline_s - (
        ESCALATE_AFTER_S if a["kind"] == "ESCALATE" else ACT_AFTER_S)) * 1000]  # fmt: skip
    assert not early, early[:3]
    kinds = Counter(str(a["kind"]) for a in actions)
    EVIDENCE["sla"] = {
        "open_cashless_cases_timed": len(timed), "auto_approved": len(auto), "to_supervisor": len(supervisor),
        "discharge_cases_not_yet_due": len(discharge), "reviewed_cases": len(reviewed),
        "sla_actions_on_reviewed_cases": dict(sla_on_reviewed), "sla_actions_emitted": dict(kinds),
        "fired_early": len(early), "seconds_to_resolve_overdue": seconds_to_resolve,
        "reviewer_handoff_kept": True,
    }  # fmt: skip


def test_a_late_reviewer_loses_and_a_supervisor_decides(env: dict[str, Any]) -> None:
    auto = [str(r[0]) for r in _db("SELECT request_id FROM review_cases WHERE decided_by = 'SLA_TIMER' LIMIT 1")]
    assert auto, "the SLA test auto-approved no case"
    with httpx.Client(timeout=30) as c:
        late = _post(c, env["url"], auto[0], "reviewer-d", "REJECT", 0)
        assert late.status_code == 409, late.text
        body = late.json()
        assert body["decided_by"] == "SLA_TIMER" and body["final_action"] == "APPROVE", body
        sup = _cases("SUPERVISOR")
        assert sup, "no case was handed to a supervisor"
        rid, version = sup[0]
        stale = _post(c, env["url"], rid, "supervisor-1", "APPROVE", 0)
        assert stale.status_code == 409, "an action at the old version loses"
        ok = _post(c, env["url"], rid, "supervisor-1", "APPROVE", version)
        assert ok.status_code == 200 and ok.json()["status"] == "DECIDED", ok.text
    _wait("the supervisor's final decision", lambda: rid in _finals(), 120)
    assert _finals()[rid] == [("REVIEWER", "APPROVE", [])]

    # S1 in the database and in the decisions topic
    finals = _finals()
    assert all(len(v) == 1 for v in finals.values())
    reg = RegistryClient(profile()["registry"]["url"])
    decisions = harness.read_all("decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)
    per_request = Counter(str(d["request_id"]) for d in decisions if d["is_final"])
    assert max(per_request.values()) == 1, per_request.most_common(3)
    v1 = [d for d in decisions if d["decision_version"] == 1]
    assert (
        len(v1) == len({d["request_id"] for d in v1}) == len(_db("SELECT 1 FROM decisions WHERE decision_version = 1"))
    )
    page = httpx.get(f"{env['url']}/", timeout=30)
    assert page.status_code == 200 and "Review queue" in page.text
    EVIDENCE["late_and_supervisor"] = {
        "late_reviewer_conflict": body, "supervisor_case": rid, "supervisor_version": version,
        "final_decisions_total": len(finals), "final_v1_in_topic": len(v1),
        "max_final_decisions_per_request": max(per_request.values()),
        "decided_by": dict(Counter(v[0][0] for v in finals.values())),
    }  # fmt: skip
    EVIDENCE["result"] = "PASS"
