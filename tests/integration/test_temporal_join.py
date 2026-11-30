"""Phase 3 DoD: the temporal join equals a batch reference for every request, and the planted past-effective
endorsement case is handled (a correction is emitted).

Real Tier A services end to end: generated files -> Postgres (policy versions) -> Debezium -> Kafka;
requests and network-status changes -> Kafka; Flink temporal-policy job -> preauth.validated +
policy.corrections. Run with Tier A up (`make local-up`, Flink jars built).
"""

from __future__ import annotations

import json
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from pulse.common import topics
from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness
from pulse.replay.files import load_policy_seed, replay
from pulse.replay.reference import FIELDS, temporal_reference
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "phase3"
TOPICS = ["preauth.requested", "provider.status", "policy.changes", "preauth.validated", "policy.corrections",
          "preauth.requested.dlq"]  # fmt: skip


def _avro_field(rec: dict[str, Any]) -> dict[str, Any]:
    return {f: rec.get(f) for f in FIELDS}


@pytest.fixture(scope="module")
def dataset(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("phase3")
    p = load_profile("fast")
    generate_files(Engine(World(p, p.seed_default, ANCHOR_MS), Window(0, 2, warm_days=10)), out)
    return out


def test_temporal_join_equals_batch_reference(dataset: Path) -> None:
    cfg = profile()
    topics.apply(cfg["kafka"]["bootstrap"], replication=1)  # every declared topic exists (incl. Debezium heartbeat)
    flink = harness.Flink()
    flink.cancel_all()
    run = uuid.uuid4().hex[:6]
    harness.debezium_remove_all("policy-admin-cdc", "pulse_policy_slot")
    harness.reset_topics(TOPICS)
    seed = load_policy_seed(dataset, cfg["postgres"]["policy_admin_dsn"])
    seed_rows = sum(seed.values())
    harness.debezium_register(
        ROOT / "infra" / "local" / "connect" / "debezium-policy.json",
        name=f"policy-admin-cdc-{run}",
        slot=f"pulse_policy_slot_{run}",
    )
    t0 = time.monotonic()
    while harness.end_offsets("policy.changes") < seed_rows:  # Debezium's initial snapshot
        assert time.monotonic() - t0 < 600, "Debezium snapshot did not complete"
        time.sleep(2)
    snapshot_s = time.monotonic() - t0

    job = flink.submit(
        "temporal-policy",
        "io.pulse.flink.policy.TemporalPolicyJob",
        ["--start-from", "earliest", "--group", f"flink-temporal-{run}", "--tx-prefix", f"tp-corr-{run}",
         "--checkpoint-ms", "2000", "--policy-wait-seconds", "20"],
    )  # fmt: skip
    flink.wait_running(job)
    # steady state: the policy job has absorbed the snapshot before traffic flows (no startup race)
    t1 = time.monotonic()
    while harness.group_lag(f"flink-temporal-{run}", "policy.changes") > 0:
        assert time.monotonic() - t1 < 300, "Flink did not absorb the policy snapshot"
        time.sleep(2)
    replay_stats = replay(dataset, streams=("preauth.requested", "provider.status", "policy.changes"))
    harness.wait_quiet(["policy.changes", "preauth.validated", "policy.corrections"], idle_s=25)

    reg = RegistryClient(cfg["registry"]["url"])
    vser = AvroSerde(reg, "preauth.validated", load_schema("preauth.validated"))
    cser = AvroSerde(reg, "policy.corrections", load_schema("policy.corrections"))
    validated = harness.read_all("preauth.validated", vser.deserialize)
    corrections = harness.read_all("policy.corrections", cser.deserialize)
    latest: dict[str, dict[str, Any]] = {}
    for v in validated:
        if v["request_id"] not in latest or v["revision"] > latest[v["request_id"]]["revision"]:
            latest[v["request_id"]] = v
    for c in corrections:
        v = vser.deserialize(c["validated"])
        if v["request_id"] not in latest or v["revision"] > latest[v["request_id"]]["revision"]:
            latest[v["request_id"]] = v

    reference = temporal_reference(dataset)
    mismatches = []
    for rid, ref in reference.items():
        got = latest.get(rid)
        if got is None or _avro_field(got) != ref:
            mismatches.append({"request_id": rid, "reference": ref, "flink": _avro_field(got) if got else None})

    truth = pq.read_table(dataset / "ground_truth_requests.parquet").to_pylist()
    planted_rows = [r for r in truth if "planted_backdated_endorsement" in (r.get("tags") or "")]
    # a request needs a correction only if it was delivered before the endorsement was recorded (the
    # replay preserves delivery order; requests delivered after it are joined correctly the first time)
    planted = [r["request_id"] for r in planted_rows if r["first_deliver_at"] < r["planted_change_recorded_at"]]
    corrected = {vser.deserialize(c["validated"])["request_id"] for c in corrections}
    planted_corrected = [rid for rid in planted if rid in corrected]
    causes = Counter(c["cause_table"] for c in corrections)

    GENERATED.mkdir(parents=True, exist_ok=True)
    result = {
        "requests_in_reference": len(reference),
        "requests_joined_by_flink": len(latest),
        "validated_records": len(validated),
        "duplicate_validated_records": len(validated) - len({(v["request_id"], v["revision"]) for v in validated}),
        "corrections": len(corrections),
        "corrections_by_cause": dict(causes),
        "mismatches": len(mismatches),
        "mismatch_examples": mismatches[:3],
        "planted_backdated_admissions": len({r["admission_id"] for r in planted_rows}),
        "planted_requests_delivered_before_the_endorsement": len(planted),
        "planted_backdated_corrected": len(planted_corrected),
        "debezium_snapshot_rows": seed_rows,
        "debezium_snapshot_seconds": round(snapshot_s, 1),
        "replayed": replay_stats["sent"],
        "result": "PASS" if not mismatches and planted and len(planted_corrected) == len(planted) else "FAIL",
    }
    (GENERATED / "temporal-join-vs-reference.json").write_text(json.dumps(result, indent=2, default=str) + "\n")
    flink.cancel_all()
    assert not mismatches, json.dumps(mismatches[:3], indent=1, default=str)
    assert len(latest) == len(reference)
    assert planted, "the generator must plant past-effective endorsements"
    assert sorted(planted_corrected) == sorted(planted), "every planted backdated endorsement is corrected"
