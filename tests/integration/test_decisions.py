"""Phase 5 DoD at Tier A: S1 (one decision per request, at most one final), S5 (replays create no duplicate
side effects), S7 (re-scoring a logged vector with its logged model is bit-identical), notifications received
once despite redelivery, and the decision service killed mid-batch at three points.

Real services: generated files -> Debezium/Kafka -> Flink temporal-policy + request-features jobs ->
preauth.enriched -> `pulse decide run` (subprocesses: Kafka transactions + Postgres) -> decisions + outbox ->
`pulse outbox relay` -> `pulse outbox notifier` (the hospital side).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.parquet as pq
import pytest

from pulse.common import topics
from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import store as dstore
from pulse.decision.model import ModelStore, Scorer
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness
from pulse.replay.files import load_policy_seed, replay
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "phase5"
PULSE = [sys.executable, "-m", "pulse.cli"]
TOPICS = ["preauth.requested", "provider.status", "policy.changes", "stay.events", "decisions", "preauth.validated",
          "policy.corrections", "preauth.enriched", "preauth.requested.dlq", "preauth.enriched.dlq",
          "reviewer.actions", "sla.actions"]  # fmt: skip


def _pulse(*args: str, env: dict[str, str] | None = None, timeout: float = 600) -> subprocess.CompletedProcess[str]:
    return subprocess.run([*PULSE, *args], capture_output=True, text=True, timeout=timeout, cwd=ROOT,
                          env={**os.environ, **(env or {})})  # fmt: skip


def _decide(
    group: str, instance: str, *, crash: str | None = None, max_batch: int = 50
) -> subprocess.CompletedProcess[str]:
    env = {"PULSE_CRASH_AT": crash} if crash else {}
    return _pulse("decide", "run", "--group", group, "--instance", instance, "--idle-exit", "6",
                  "--max-batch", str(max_batch), "--model-source", "file", env=env)  # fmt: skip


def _read(topic: str) -> list[dict[str, Any]]:
    reg = RegistryClient(profile()["registry"]["url"])
    return harness.read_all(topic, AvroSerde(reg, topic, load_schema(topic)).deserialize)


def _db(sql: str) -> list[tuple[Any, ...]]:
    with psycopg.connect(profile()["postgres"]["pulse_dsn"], autocommit=True) as conn:
        return list(conn.execute(sql).fetchall())  # trusted: the test's own SQL


@pytest.fixture(scope="module")
def enriched(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Run the pipeline once up to preauth.enriched; the tests then decide (and re-decide) from it."""
    if ModelStore().champion("pulse-fraud-bootstrap") is None:
        out = _pulse("ml", "bootstrap", timeout=1200)
        assert out.returncode == 0, out.stderr[-3000:]
    data = tmp_path_factory.mktemp("phase5")
    p = load_profile("fast")
    generate_files(Engine(World(p, p.seed_default + 5, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    cfg = profile()
    topics.apply(cfg["kafka"]["bootstrap"], replication=1)
    flink = harness.Flink()
    flink.cancel_all()
    rid = uuid.uuid4().hex[:6]
    harness.debezium_remove_all("policy-admin-cdc", "pulse_policy_slot")
    harness.reset_topics(TOPICS)
    seed = load_policy_seed(data, cfg["postgres"]["policy_admin_dsn"])
    harness.debezium_register(ROOT / "infra" / "local" / "connect" / "debezium-policy.json",
                              name=f"policy-admin-cdc-{rid}", slot=f"pulse_policy_slot_{rid}")  # fmt: skip
    t0 = time.monotonic()
    while harness.end_offsets("policy.changes") < sum(seed.values()):
        assert time.monotonic() - t0 < 600, "Debezium snapshot did not complete"
        time.sleep(2)
    common = ["--start-from", "earliest", "--checkpoint-ms", "5000", "--parallelism", "2"]
    tp = flink.submit("temporal-policy", "io.pulse.flink.policy.TemporalPolicyJob",
                      [*common, "--group", f"flink-temporal-{rid}", "--tx-prefix", f"tp-{rid}",
                       "--policy-wait-seconds", "20"])  # fmt: skip
    rf = flink.submit("features", "io.pulse.flink.features.RequestFeaturesJob",
                      [*common, "--group", f"flink-rf-{rid}"])  # fmt: skip
    for j in (tp, rf):
        flink.wait_running(j)
    while harness.group_lag(f"flink-temporal-{rid}", "policy.changes") > 0:
        assert time.monotonic() - t0 < 900, "Flink did not absorb the policy snapshot"
        time.sleep(2)
    replay(data, speed=1200.0, streams=("preauth.requested", "provider.status", "policy.changes", "stay.events"))
    harness.wait_quiet(["preauth.validated", "preauth.enriched"], idle_s=15)
    flink.cancel_all()
    rows = _read("preauth.enriched")
    truth = {r["request_id"]: r for r in pq.read_table(data / "ground_truth_requests.parquet").to_pylist()}
    return {"rows": rows, "requests": {r["request_id"] for r in rows}, "truth": truth, "rid": rid}


def _fresh_decision_state() -> None:
    harness.reset_topics(["decisions"])
    dstore.init_db(profile()["postgres"]["pulse_dsn"])
    dstore.reset(profile()["postgres"]["pulse_dsn"])


def _check_exactly_once(requests: set[str]) -> dict[str, Any]:
    decisions = _read("decisions")
    per_request = Counter(d["request_id"] for d in decisions)
    db = _db("SELECT request_id, published FROM decisions WHERE decision_version = 0")
    return {
        "requests": len(requests), "decision_records": len(decisions),
        "duplicated_in_topic": sum(1 for n in per_request.values() if n > 1),
        "missing_in_topic": len(requests - set(per_request)), "rows_in_db": len(db),
        "unpublished_rows": sum(1 for _r, pub in db if not pub),
        "outbox_rows": _db("SELECT count(*) FROM outbox")[0][0],
    }  # fmt: skip


def test_decisions_effectively_once_end_to_end(enriched: dict[str, Any]) -> None:
    _fresh_decision_state()
    group, inst = f"decision-service-{enriched['rid']}", f"e2e-{enriched['rid']}"
    notifier = subprocess.Popen([*PULSE, "outbox", "notifier", "--port", "8095"], cwd=ROOT,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)  # fmt: skip
    try:
        run = _decide(group, inst)
        assert run.returncode == 0, run.stderr[-3000:]
        stats = json.loads(run.stdout.strip().splitlines()[-1])
        # the relay crashes once after 25 deliveries (none marked), then delivers everything: redelivery happens
        first = _pulse("outbox", "relay", "--idle-exit", "2", "--crash-after", "25")
        assert first.returncode == 137
        second = _pulse("outbox", "relay", "--idle-exit", "2")
        assert second.returncode == 0, second.stderr[-2000:]
        once = _check_exactly_once(enriched["requests"])
        inbox = _db("SELECT count(*), coalesce(sum(deliveries), 0), coalesce(max(deliveries), 0)"
                    " FROM hospital_inbox")[0]  # fmt: skip

        # S5: replay the whole input (a deliberate offset reset) -> no new decisions, rows or notifications
        harness.reset_consumer_group(group, "preauth.enriched")
        again = _decide(group, inst)
        assert again.returncode == 0, again.stderr[-3000:]
        replay_stats = json.loads(again.stdout.strip().splitlines()[-1])
        after = _check_exactly_once(enriched["requests"])
        third = _pulse("outbox", "relay", "--idle-exit", "2")
        inbox_after = _db("SELECT count(*), coalesce(sum(deliveries), 0) FROM hospital_inbox")[0]
    finally:
        notifier.terminate()
        notifier.wait(10)

    # S7: re-score every model-scored decision from its logged vector and logged model version
    decisions = _read("decisions")
    store = ModelStore()
    scorers: dict[tuple[str, str], Scorer] = {}
    rescored = mismatched = 0
    for d in decisions:
        if d["fraud_score"] is None:
            continue
        key = (d["model_name"], d["model_version"])
        if key not in scorers:
            scorers[key] = Scorer(store, *key)
            assert scorers[key].meta.sha256 == d["model_sha256"]
        score, _top = scorers[key].score({f["name"]: f["value"] for f in d["features"]})
        rescored += 1
        mismatched += score != d["fraud_score"]

    truth = enriched["truth"]
    outcome_vs_truth = Counter(
        (d["outcome"] == "REJECT", truth[d["request_id"]]["expected_rule_outcome"] != "ELIGIBLE")
        for d in decisions if d["request_id"] in truth
    )  # fmt: skip
    finals = _db("SELECT request_id, count(*) FROM decisions WHERE is_final GROUP BY request_id HAVING count(*) > 1")
    result = {
        "service_run": stats, "exactly_once": once, "notifications": {"stored": inbox[0], "deliveries": inbox[1],
        "max_deliveries_of_one": inbox[2]}, "relay_crash_run_exit": first.returncode,
        "replay_run": replay_stats, "after_replay": after, "notifications_after_replay": {"stored": inbox_after[0],
        "deliveries": inbox_after[1], "relay_exit": third.returncode},
        "s7_rescored": rescored, "s7_mismatched": mismatched, "requests_with_two_final_decisions": len(finals),
        "outcomes": dict(Counter(d["outcome"] for d in decisions)),
        "reject_agrees_with_ground_truth": {f"{k[0]}/{k[1]}": v for k, v in outcome_vs_truth.items()},
    }  # fmt: skip
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "decisions-effectively-once.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    # S1
    assert once["missing_in_topic"] == 0 and once["duplicated_in_topic"] == 0, once
    assert once["rows_in_db"] == once["requests"] == once["outbox_rows"] and once["unpublished_rows"] == 0, once
    assert not finals
    # notifications: each stored once although some were delivered twice
    assert inbox[0] == once["outbox_rows"] and inbox[1] > inbox[0]
    # S5
    assert after == once, (after, once)
    assert replay_stats["decided"] == 0 and replay_stats["replay_skipped"] == once["requests"], replay_stats
    assert inbox_after[0] == inbox[0]
    # S7
    assert rescored > 0 and mismatched == 0


@pytest.mark.parametrize("point", ["after_pg_commit", "after_produce", "after_kafka_commit"])
def test_decision_service_killed_mid_batch(enriched: dict[str, Any], point: str) -> None:
    """kill -9 at a crash point on the 3rd batch, restart until caught up: still exactly one decision each."""
    _fresh_decision_state()
    group, inst = f"decision-kill-{point}-{enriched['rid']}", f"kill-{point}-{enriched['rid']}"
    crashed = _decide(group, inst, crash=f"{point}:3")
    assert crashed.returncode == 137, crashed.stderr[-2000:]
    restarts = 0
    while True:
        run = _decide(group, inst)
        restarts += 1
        assert run.returncode == 0, run.stderr[-3000:]
        if harness.group_lag(group, "preauth.enriched") == 0:
            break
        assert restarts < 5
    stats = json.loads(run.stdout.strip().splitlines()[-1])
    once = _check_exactly_once(enriched["requests"])
    GENERATED.mkdir(parents=True, exist_ok=True)
    out = GENERATED / "kill-mid-batch.json"
    prev = json.loads(out.read_text()) if out.exists() else {}
    prev[point] = {"restart_stats": stats, "exactly_once": once}
    out.write_text(json.dumps(prev, indent=2, default=str) + "\n")
    assert once["missing_in_topic"] == 0 and once["duplicated_in_topic"] == 0, once
    assert once["rows_in_db"] == once["requests"] and once["unpublished_rows"] == 0, once
    if point == "after_pg_commit":
        assert stats["reemitted"] > 0, "the crashed batch's stored decisions were re-emitted"
