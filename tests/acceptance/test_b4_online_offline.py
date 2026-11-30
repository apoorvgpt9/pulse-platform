"""B4: online equals offline, and history can be replayed (PLAN.md §1.1).

One run over 30 simulated days (Tier A, real services):
1. the live pipeline decides every request (temporal join -> request features -> decision service);
2. the Flink Iceberg sink copies every topic into the lake, exactly once (rows = Kafka records, no duplicates);
3. offline point-in-time features computed from the Iceberg history equal the feature vectors logged at
   decision time: zero skew for exact features, the t-digest median within its rank-error tolerance;
4. a Kappa-style backfill (the same Flink feature code, reading Iceberg, writing a new table) reproduces the
   logged vectors;
5. re-scoring every logged decision from its logged vector and model version is bit-identical (S7);
6. a challenger trained on the offline store is compared with the champion in shadow.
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

import numpy as np
import psycopg
import pytest

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import store as dstore
from pulse.decision.model import ModelStore, Scorer
from pulse.features import definitions, offline
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.ml import bootstrap, lifecycle
from pulse.ml.labels import DAY_MS, labels_for
from pulse.offline import lake
from pulse.replay import harness, pipelines
from pulse.replay.reference import temporal_reference
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.acceptance, pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "b4"
DAYS = int(os.environ.get("PULSE_B4_DAYS", "30"))
# Paced like live traffic (3,000x: 30 days in about 15 minutes). An unpaced replay saturates the 4 cores and the
# wall-clock watermark assumption fails (ADR 0029 records the numbers); B4 is about live behaviour.
SPEED = float(os.environ.get("PULSE_B4_SPEED", "3000"))
ICEBERG_JAR = ROOT / "flink" / "jobs" / "iceberg-sink" / "build" / "libs" / "iceberg-sink-0.1.0.jar"


def _wait_decided(n: int, timeout_s: float = 1800) -> None:
    t0 = time.monotonic()
    while True:
        with psycopg.connect(profile()["postgres"]["pulse_dsn"], autocommit=True) as c:
            got = c.execute("SELECT count(*) FROM decisions WHERE decision_version = 0").fetchone()[0]
        if got >= n:
            return
        assert time.monotonic() - t0 < timeout_s, f"only {got}/{n} requests decided"
        time.sleep(3)


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    if not ICEBERG_JAR.exists():
        pytest.skip(f"{ICEBERG_JAR} missing (cd flink && ./gradlew :jobs:iceberg-sink:shadowJar)")
    data = tmp_path_factory.mktemp("b4")
    p = load_profile("fast")
    p = p.model_copy(update={"stay_events_per_day": 1.0})  # no filler stay events: no request feature reads them
    t0 = time.monotonic()
    generate_files(Engine(World(p, p.seed_default + 40, ANCHOR_MS), Window(0, DAYS, warm_days=10)), data)
    gen_s = time.monotonic() - t0

    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    lake.init()
    lake.reset()  # this run's topics restart at offset 0: an earlier run's rows would share coordinates
    procs: dict[str, subprocess.Popen[str]] = {}

    def start_decisions(rid: str) -> None:  # the decision service runs alongside the replay, as live
        procs["decide"] = subprocess.Popen(
            [sys.executable, "-m", "pulse.cli", "decide", "run", "--group", f"decision-b4-{rid}", "--instance",
             f"b4-{rid}", "--idle-exit", "60"], cwd=ROOT, env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"},
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)  # fmt: skip

    t1 = time.monotonic()
    pipe = pipelines.run_until_enriched(data, speed=SPEED, cancel=True, before_replay=start_decisions)
    requests = {r["request_id"] for r in harness.read_all(
        "preauth.enriched", AvroSerde(RegistryClient(profile()["registry"]["url"]), "preauth.enriched",
                                      load_schema("preauth.enriched")).deserialize)}  # fmt: skip
    _wait_decided(len(requests))
    decide = procs["decide"]
    out, err = decide.communicate(timeout=900)
    assert decide.returncode == 0, err[-3000:]
    decide_s = time.monotonic() - t1

    flink = harness.Flink()
    rid = uuid.uuid4().hex[:6]
    jar = flink.upload(ICEBERG_JAR)
    t2 = time.monotonic()
    sink = flink.run(jar, "io.pulse.flink.iceberg.IcebergSinkJob",
                     ["--bounded", "true", "--start-from", "earliest", "--group", f"flink-iceberg-b4-{rid}",
                      "--checkpoint-ms", "5000", "--parallelism", "2"])  # fmt: skip
    flink.wait_finished(sink, timeout_s=1800)
    sink_s = time.monotonic() - t2
    t3 = time.monotonic()
    bf = flink.run(jar, "io.pulse.flink.iceberg.FeatureBackfillJob",
                   ["--run", f"b4-{rid}", "--checkpoint-ms", "10000", "--parallelism", "2"])  # fmt: skip
    flink.wait_finished(bf, timeout_s=3000)
    backfill_s = time.monotonic() - t3
    return {"data": data, "rid": rid, "requests": requests, "pipeline": pipe, "decide_stats": out.strip()[-500:],
            "speed": SPEED, "seconds": {"generate": round(gen_s, 1), "replay": pipe["replay_seconds"],
                                        "pipeline_and_decisions": round(decide_s, 1),
                        "iceberg_sink": round(sink_s, 1), "backfill": round(backfill_s, 1)}}  # fmt: skip


def test_b4_online_equals_offline_and_history_replays(run: dict[str, Any]) -> None:
    fs = definitions.load()
    GENERATED.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {"days": DAYS, "seconds": run["seconds"], "requests": len(run["requests"])}

    # 1. the lake holds every committed Kafka record exactly once
    topics = ["preauth.requested", "stay.events", "preauth.validated", "preauth.enriched", "decisions"]
    coords = lake.coordinates(topics)
    reg = RegistryClient(profile()["registry"]["url"])
    lake_check = {}
    for t in topics:
        kafka = harness.read_all(t, AvroSerde(reg, t, load_schema(t)).deserialize)
        rows = coords.get(t, [])
        lake_check[t] = {"kafka_records": len(kafka), "lake_rows": len(rows), "distinct": len(set(rows)),
                         "same_coordinates": set(rows) == {(r["_partition"], r["_offset"]) for r in kafka}}  # fmt: skip
    report["lake_exactly_once"] = lake_check

    # 2. offline point-in-time reference over the history in Iceberg vs the vectors logged with decisions
    rows = lake.raw_rows(["preauth.validated", "stay.events", "decisions"])
    validated = lake.records("preauth.validated", rows)
    stays = lake.records("stay.events", rows)
    decisions = lake.records("decisions", rows)
    ref = offline.compute(fs, [offline.to_rec("preauth.validated", r, fs) for r in validated],
                          [offline.to_rec("stay.events", r, fs) for r in stays],
                          [offline.to_rec("decisions", r, fs) for r in decisions])  # fmt: skip
    logged = {d["request_id"]: {f["name"]: f["value"] for f in d["features"]} for d in decisions
              if d["decision_version"] == 0}  # fmt: skip
    exact = [f for f in fs.features if f.exact]
    skew: Counter[str] = Counter()
    sketch_bad = derived_bad = 0
    examples: list[dict[str, Any]] = []
    for rid, want in ref.vectors.items():
        got = logged.get(rid)
        if got is None:
            skew["<no logged decision>"] += 1
            continue
        for f in exact:
            if got.get(f.name) != want.get(f.name):
                skew[f.name] += 1
                if len(examples) < 5:
                    examples.append({"request_id": rid, "feature": f.name, "logged": got.get(f.name),
                                     "offline": want.get(f.name)})  # fmt: skip
        for f in fs.features:
            if f.agg == "median":
                sketch_bad += not offline.median_within_tolerance(got.get(f.name), ref.windows[rid][f.name],
                                                                  f.scale, f.tolerance_rank_error)  # fmt: skip
            elif f.entity == "derived" and offline.derived_feature(f, got) != got.get(f.name):
                derived_bad += 1
    with psycopg.connect(profile()["postgres"]["pulse_dsn"], autocommit=True) as c:
        late = c.execute("SELECT coalesce(sum((explanation->>'late_visibility_exceptions')::int), 0)"
                         " FROM decisions").fetchone()[0]  # fmt: skip
    report["online_vs_offline"] = {
        "requests_offline": len(ref.vectors), "decisions_logged": len(logged), "exact_features": len(exact),
        "exact_skew": dict(skew), "examples": examples, "sketch_outside_tolerance": sketch_bad,
        "derived_inconsistent": derived_bad, "late_visibility_exceptions": late,
    }  # fmt: skip

    # 3. the Kappa-style backfill (same Flink feature code over Iceberg) reproduces the logged vectors
    backfilled = lake.vectors(fs.id, f"b4-{run['rid']}")
    bf_diff: Counter[str] = Counter()
    for rid, row in backfilled.items():
        got = logged.get(rid)
        if got is None:
            bf_diff["<no logged decision>"] += 1
            continue
        for name, value in zip(row["names"], row["feature_values"], strict=True):
            if got.get(name) != value:
                bf_diff[name] += 1
    report["backfill_vs_logged"] = {"vectors": len(backfilled), "differences": dict(bf_diff),
                                    "missing": len(set(logged) - set(backfilled))}  # fmt: skip

    # 4. S7: re-scoring every logged decision with its logged model version
    store = ModelStore()
    scorers: dict[tuple[str, str], Scorer] = {}
    rescored = mismatched = 0
    for d in decisions:
        if d["fraud_score"] is None:
            continue
        key = (d["model_name"], d["model_version"])
        if key not in scorers:
            scorers[key] = Scorer(store, *key)
        score, _ = scorers[key].score({f["name"]: f["value"] for f in d["features"]})
        rescored += 1
        mismatched += score != d["fraud_score"]
    report["s7_rescoring"] = {"rescored": rescored, "bit_identical": rescored - mismatched}

    # 5. a challenger trained on the offline store, compared with the champion in shadow
    cfg = bootstrap.model_config()
    manifest = json.loads((run["data"] / "manifest.json").read_text())
    labels = labels_for(run["data"], int(manifest["end_ms"]) + 120 * DAY_MS, 90 * DAY_MS)  # verdicts matured
    joined = temporal_reference(run["data"])
    city = {r["request_id"]: r["hospital_city"] for r in validated}
    times = {r["request_id"]: int(r["event_time"]) for r in validated}
    attrs = {rid: {"member_age_band": str(joined.get(rid, {}).get("member_age_band")),
                   "member_gender": str(joined.get(rid, {}).get("member_gender")),
                   "hospital_city": str(city.get(rid))} for rid in ref.vectors}  # fmt: skip
    vecs = {}
    for rid, v in ref.vectors.items():  # offline exact median for the sketch features, then derived ones
        vv = dict(v)
        for f in fs.features:
            if f.agg == "median":
                vals = ref.windows[rid][f.name]
                vv[f.name] = float(np.median(vals)) * f.scale if vals else None
        for f in fs.features:
            if f.entity == "derived":
                vv[f.name] = offline.derived_feature(f, vv)
        vecs[rid] = vv
    cand = lifecycle.train_on_vectors(vecs, labels, times, attrs, cfg, note="challenger trained on the offline store")
    champ = [d for d in decisions if d["fraud_score"] is not None]
    import lightgbm as lgb

    booster = lgb.Booster(model_str=cand.model_text)  # the candidate's exact bytes, scoring the logged vectors
    logged_vecs = [{f["name"]: f["value"] for f in d["features"]} for d in champ]
    xs = np.array([[np.nan if v.get(n) is None else float(v[n]) for n in cfg["features"]] for v in logged_vecs],
                  dtype=np.float64)  # fmt: skip
    cs = booster.predict(xs, num_threads=1) if champ else np.array([])
    a = np.array([d["fraud_score"] for d in champ])
    thr = float(cfg["gate"]["fairness"]["threshold"])
    agree = float(((a >= thr) == (cs >= thr)).mean()) if champ else None
    report["challenger_on_offline_store"] = {
        "sha256": cand.sha256, "gate_passed": cand.passed, "gate_reasons": cand.reasons,
        "roc_auc": cand.metrics["roc_auc"], "pr_auc": cand.metrics["pr_auc"],
        "rows_train": cand.card["training_data"]["rows_train"],
        "rows_validation": cand.card["training_data"]["rows_validation"],
        "shadow_vs_champion": {"decisions": len(champ), "agreement_at_threshold": agree,
                               "score_correlation": float(np.corrcoef(a, cs)[0, 1]) if len(champ) > 2 else None},
    }  # fmt: skip
    lake_ok = all(v["lake_rows"] == v["distinct"] == v["kafka_records"] and v["same_coordinates"]
                  for v in lake_check.values())  # fmt: skip
    ok = (lake_ok and not skew and sketch_bad == 0 and derived_bad == 0 and not bf_diff
          and len(backfilled) == len(logged) and rescored > 0 and mismatched == 0)  # fmt: skip
    report["result"] = "PASS" if ok else "FAIL"
    (GENERATED / "b4-online-offline.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    assert ok, json.dumps({k: report[k] for k in ("lake_exactly_once", "online_vs_offline", "backfill_vs_logged",
                                                   "s7_rescoring")}, indent=1, default=str)  # fmt: skip
