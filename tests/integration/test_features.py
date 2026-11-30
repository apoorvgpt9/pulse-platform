"""Phase 4 DoD at Tier A: S2/B3 (window features equal a batch recomputation after corrections) and, ahead of
B4, the request-time point-in-time vectors equal the offline reference computed from the same Kafka records.

Real services end to end: generated files -> Postgres/Debezium + Kafka -> Flink temporal-policy job ->
preauth.validated -> Flink request-features job (preauth.enriched, Valkey) and window-features job
(features.updates, Valkey). Stay events carry planted hospital outages (late batches hours late, beyond the
allowed lateness). The replay is paced (1 wall second = 20 simulated minutes) so ingest-time ordering,
idle partitions and the wall-clock watermark advance behave as they do live.

Decisions do not exist before Phase 5: a stand-in fixture (one final decision per request, 400 ms after the
request, outcome from the generator's expected rule outcome) feeds the decision-derived features.
"""

from __future__ import annotations

import json
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pulse.common import topics
from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.features import definitions, offline, windows
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay import harness
from pulse.replay.files import load_policy_seed, replay
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "phase4"
SPEED = 1200.0
TOPICS = ["preauth.requested", "provider.status", "policy.changes", "stay.events", "decisions", "preauth.validated",
          "policy.corrections", "preauth.enriched", "features.updates", "preauth.requested.dlq", "stay.events.dlq",
          "preauth.enriched.dlq"]  # fmt: skip


def standin_decisions(dataset: Path) -> int:
    """One final decision per request (a fixture until the Phase 5 decision service exists)."""
    rows = []
    for t in pq.read_table(dataset / "ground_truth_requests.parquet").to_pylist():
        eligible = t["expected_rule_outcome"] == "ELIGIBLE"
        outcome = ("PEND" if t["is_fraud"] else "APPROVE") if eligible else "REJECT"
        decided = int(t["first_deliver_at"]) + 400
        rows.append({
            "decision_id": f"D-{t['request_id']}-0", "request_id": t["request_id"], "decision_version": 0,
            "member_token": t["member_token"], "hospital_id": t["hospital_id"], "policy_id": t["policy_id"],
            "request_type": t["request_type"], "outcome": outcome, "is_final": True, "approved_amount_paise": None,
            "reason_codes": [], "decided_by": "RULES", "rules_fired": [], "fraud_score": None, "model_name": None,
            "model_version": None, "model_sha256": None, "scorer_version": None, "feature_set": None,
            "features": [], "shap_top": [], "challenger_score": None, "challenger_version": None,
            "flags": ["TEST_STAND_IN"], "input_topic": "preauth.enriched", "input_partition": 0, "input_offset": 0,
            "request_event_time": int(t["event_time"]), "request_ingest_time": decided - 300, "decided_at": decided,
            "sla_deadline": None, "trace_id": "0" * 32,
            "_deliver_at": decided, "_true_time": decided, "_copy": 0, "_key": t["member_token"],
        })  # fmt: skip
    rows.sort(key=lambda r: r["_deliver_at"])
    pq.write_table(pa.Table.from_pylist(rows), dataset / "decisions.parquet")
    return len(rows)


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    out = tmp_path_factory.mktemp("phase4")
    p = load_profile("fast")
    # more hospital outages than the default 2%/hospital-day, so B3 sees many beyond-lateness batches
    p = p.model_copy(update={"messiness": p.messiness.model_copy(update={"outage_probability_per_hospital_day": 0.12})})
    generate_files(Engine(World(p, p.seed_default, ANCHOR_MS), Window(0, 2, warm_days=10)), out)
    n_decisions = standin_decisions(out)

    cfg = profile()
    topics.apply(cfg["kafka"]["bootstrap"], replication=1)
    flink = harness.Flink()
    flink.cancel_all()
    rid = uuid.uuid4().hex[:6]
    harness.debezium_remove_all("policy-admin-cdc", "pulse_policy_slot")
    harness.reset_topics(TOPICS)
    seed = load_policy_seed(out, cfg["postgres"]["policy_admin_dsn"])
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
    wf = flink.submit("features", "io.pulse.flink.features.WindowFeaturesJob",
                      [*common, "--group", f"flink-wf-{rid}", "--tx-prefix", f"wf-{rid}"])  # fmt: skip
    for j in (tp, rf, wf):
        flink.wait_running(j)
    t1 = time.monotonic()
    while harness.group_lag(f"flink-temporal-{rid}", "policy.changes") > 0:
        assert time.monotonic() - t1 < 300, "Flink did not absorb the policy snapshot"
        time.sleep(2)
    t_replay = time.monotonic()
    stats = replay(
        out, speed=SPEED, streams=("preauth.requested", "provider.status", "policy.changes", "stay.events", "decisions")
    )
    harness.wait_quiet(["preauth.validated", "preauth.enriched", "features.updates"], idle_s=20)
    replay_s = time.monotonic() - t_replay
    reg = RegistryClient(cfg["registry"]["url"])

    def read(topic: str) -> list[dict[str, Any]]:
        return harness.read_all(topic, AvroSerde(reg, topic, load_schema(topic)).deserialize)

    live_updates = read("features.updates")
    restarts = {name: flink.http.get(f"{flink.rest}/jobs/{j}").json().get("status-counts") for name, j in
                (("temporal-policy", tp), ("request-features", rf), ("window-features", wf))}  # fmt: skip
    flink.cancel_all()
    # The live run never sees the end of time: its newest windows are still open. A bounded re-run of the same
    # job over the same topics ends with a final watermark from the data, so every window fires and every
    # correction timer runs (stop-with-drain does not do this: Flink drops the final watermark of a source
    # that idleness has marked idle).
    harness.reset_topics(["features.updates"])
    bf = flink.submit("features", "io.pulse.flink.features.WindowFeaturesJob",
                      [*common, "--group", f"flink-wf-bounded-{rid}", "--tx-prefix", f"wfb-{rid}", "--bounded", "true",
                       "--valkey", "none"])  # fmt: skip
    t_b = time.monotonic()
    flink.wait_finished(bf)
    bounded_s = time.monotonic() - t_b

    return {
        "dataset": out, "validated": read("preauth.validated"), "stays": read("stay.events"),
        "decisions": read("decisions"), "enriched": read("preauth.enriched"), "live_updates": live_updates,
        "updates": read("features.updates"), "stats": stats, "replay_s": replay_s, "bounded_s": bounded_s,
        "decisions_fixture": n_decisions, "restarts": restarts,
    }  # fmt: skip


def _compare(fs: definitions.FeatureSet, updates: list[dict[str, Any]], sources: dict[str, list[dict[str, Any]]],
             complete: bool) -> tuple[dict[str, Any], list[str]]:  # fmt: skip
    latest = windows.latest(updates)
    report: dict[str, Any] = {}
    failures = []
    for w in fs.windows:
        expected = windows.batch(w, fs, sources[w.source])
        got = {k: (int(u["count"]), int(u["sum"])) for k, u in latest.items() if u["feature"] == w.name}
        missing = sorted(set(expected) - set(got))
        extra = sorted(set(got) - set(expected))
        wrong = sorted(k for k in set(expected) & set(got) if expected[k] != got[k])
        mine = [u for u in updates if u["feature"] == w.name]
        report[w.name] = {
            "kind": w.kind, "windows_batch": len(expected), "windows_flink": len(got), "missing": len(missing),
            "extra": len(extra), "wrong_values": len(wrong), "updates": len(mine),
            "corrections": sum(1 for u in mine if u["is_correction"]),
            "late_updates": sum(1 for u in mine if u["revision"] > 0 and not u["is_correction"]),
            "retractions": sum(1 for u in mine if u["count"] == 0),
            "examples": [{"key": k, "batch": expected.get(k), "flink": got.get(k)}
                         for k in (missing + extra + wrong)[:3]],
        }  # fmt: skip
        # live: windows still open at the end are legitimately absent, and an open session can still merge
        # with published ones; every published tumbling/sliding window must already be exact
        bad = (missing or extra or wrong) if complete else (wrong if w.kind != "session" else [])
        if bad:
            failures.append(w.name)
    return report, failures


def test_window_features_equal_batch_recomputation(run: dict[str, Any]) -> None:
    """S2 / B3: every published live window is exact, and after the bounded run (final watermark) every window,
    corrections included, equals the batch recomputation over the same events."""
    fs = definitions.load()
    sources = {
        "preauth.validated": _dedupe(run["validated"]),
        "stay.events": run["stays"],
        "decisions": run["decisions"],
    }
    live, live_fail = _compare(fs, run["live_updates"], sources, complete=False)
    full, full_fail = _compare(fs, run["updates"], sources, complete=True)
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "b3-windows-vs-batch.json").write_text(json.dumps({
        "result": "FAIL" if live_fail or full_fail else "PASS",
        "bounded_run": full, "live_run": live, "stay_events": len(run["stays"]), "validated": len(run["validated"]),
        "decisions_fixture": run["decisions_fixture"], "replayed": run["stats"]["sent"],
        "replay_seconds": round(run["replay_s"], 1), "speed": SPEED, "bounded_run_seconds": round(run["bounded_s"], 1),
        "job_status_counts": run["restarts"],
    }, indent=2, default=str) + "\n")  # fmt: skip
    assert not live_fail, json.dumps({k: live[k] for k in live_fail}, indent=1, default=str)
    assert not full_fail, json.dumps({k: full[k] for k in full_fail}, indent=1, default=str)
    # the late path really ran: in the live run, outage batches beyond the allowed lateness produced corrections
    # (which events are late depends on how far the reader has got, so the bounded run may see fewer)
    assert live["hospital_interim_billed_1h"]["corrections"] > 0
    assert live["admission_stay_session"]["corrections"] > 0


def _dedupe(validated: list[dict[str, Any]]) -> list[dict[str, Any]]:
    first: dict[str, dict[str, Any]] = {}
    for r in sorted(validated, key=lambda r: (r["_partition"], r["_offset"])):
        first.setdefault(r["request_id"], r)
    return list(first.values())


def test_request_vectors_equal_offline_point_in_time_reference(run: dict[str, Any]) -> None:
    """S4 at Tier A: logged vectors equal the offline point-in-time computation (exact features bit for bit,
    the sketch median within its rank-error tolerance)."""
    fs = definitions.load()
    ref = offline.compute(
        fs,
        [offline.to_rec("preauth.validated", r, fs) for r in run["validated"]],
        [offline.to_rec("stay.events", r, fs) for r in run["stays"]],
        [offline.to_rec("decisions", r, fs) for r in run["decisions"]],
    )
    online: dict[str, dict[str, Any]] = {}
    for e in run["enriched"]:
        online.setdefault(e["request_id"], e)  # at-least-once: deterministic duplicates are identical
    exact_mismatch: Counter[str] = Counter()
    examples: list[dict[str, Any]] = []
    sketch_ok = sketch_bad = derived_bad = late = 0
    duplicates = len(run["enriched"]) - len(online)
    for rid, want in ref.vectors.items():
        got = online.get(rid)
        if got is None:
            exact_mismatch["<missing vector>"] += 1
            continue
        late += got["late_visibility_exceptions"]
        vals = {f["name"]: f["value"] for f in got["features"]}
        for f in fs.features:
            if f.exact:
                if vals.get(f.name) != want.get(f.name):
                    exact_mismatch[f.name] += 1
                    if len(examples) < 5:
                        examples.append({"request_id": rid, "feature": f.name, "online": vals.get(f.name),
                                         "offline": want.get(f.name)})  # fmt: skip
            elif f.agg == "median":
                ok = offline.median_within_tolerance(vals.get(f.name), ref.windows[rid][f.name], f.scale,
                                                     f.tolerance_rank_error)  # fmt: skip
                sketch_ok += ok
                sketch_bad += not ok
            else:  # derived from the online median: must be consistent with it exactly
                again = offline.derived_feature(f, vals)
                if again != vals.get(f.name):
                    derived_bad += 1
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "request-features-vs-offline.json").write_text(json.dumps({
        "result": "PASS" if not exact_mismatch and not sketch_bad and not derived_bad and not late else "FAIL",
        "feature_set": fs.id, "requests_reference": len(ref.vectors), "vectors_online": len(online),
        "duplicate_vectors": duplicates, "exact_features": sum(1 for f in fs.features if f.exact),
        "exact_mismatches": dict(exact_mismatch), "examples": examples,
        "sketch_within_tolerance": sketch_ok, "sketch_outside_tolerance": sketch_bad,
        "derived_inconsistent": derived_bad, "late_visibility_exceptions": late,
        "non_null_share": {f.name: round(sum(1 for v in ref.vectors.values() if v.get(f.name) not in (None, 0.0))
                                         / max(len(ref.vectors), 1), 3) for f in fs.features if f.exact},
    }, indent=2, default=str) + "\n")  # fmt: skip
    assert not exact_mismatch, json.dumps({"mismatches": dict(exact_mismatch), "examples": examples}, default=str)
    assert sketch_bad == 0 and derived_bad == 0
    assert late == 0, "late visibility exceptions must be zero in a healthy run"
