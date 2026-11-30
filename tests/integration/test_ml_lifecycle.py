"""Phase 6 DoD: training is reproducible (same data and seed give the same model hash), and the approval gate
blocks a planted unfair model; plus the challenger scored in shadow on live traffic, drift (PSI) against the
training baseline, and delayed-label performance tracking.

Needs Tier A with MLflow (`make local-up`). The governed training dataset (110 simulated days, see
config/models/fraud.yaml) is generated once and cached under .data/training.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import pytest

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.decision import store as dstore
from pulse.decision.model import ModelStore
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.ml import bootstrap, drift, lifecycle, performance
from pulse.ml.labels import DAY_MS
from pulse.ml.registry import GateRefusedError, Registry
from pulse.replay import harness, pipelines
from tests.conftest import ANCHOR_MS

pytestmark = [pytest.mark.integration, pytest.mark.slow]
ROOT = Path(__file__).resolve().parents[2]
GENERATED = ROOT / "docs" / "_generated" / "ml"


@pytest.fixture(scope="module")
def registry() -> Registry:
    return Registry()


@pytest.fixture(scope="module")
def champion(registry: Registry) -> lifecycle.Candidate:
    cand = lifecycle.train_candidate(note="governed champion (Phase 6)")
    assert cand.passed, cand.reasons
    version = lifecycle.register(cand, registry, promote="champion")
    lifecycle.write_report(cand, version, "champion")
    return cand


def test_training_is_reproducible(champion: lifecycle.Candidate, registry: Registry) -> None:
    again = lifecycle.train_candidate(reuse_frame=False)  # features, labels and model all recomputed
    assert again.model_text == champion.model_text
    assert again.sha256 == champion.sha256
    assert registry.find(champion.name, champion.sha256) is not None  # registered once: same bytes, same version
    GENERATED.mkdir(parents=True, exist_ok=True)
    (GENERATED / "reproducibility.json").write_text(json.dumps(
        {"sha256_first": champion.sha256, "sha256_second": again.sha256, "identical_bytes": True,
         "version": registry.find(champion.name, champion.sha256)}, indent=2) + "\n")  # fmt: skip


def test_gate_blocks_a_planted_unfair_model(champion: lifecycle.Candidate, registry: Registry) -> None:
    before = registry.alias(champion.name, "champion")
    unfair = lifecycle.train_candidate(planted_unfair=True, note="negative control: gender proxy + biased labels")
    version = lifecycle.register(unfair, registry)  # registered for the audit trail, never promoted
    lifecycle.write_report(unfair, version, "planted-unfair")
    assert not unfair.passed
    assert any(r.startswith("fpr_gap[member_gender]") for r in unfair.reasons), unfair.reasons
    assert registry.tags(unfair.name, version)["gate"] == "failed"
    with pytest.raises(GateRefusedError):
        registry.set_alias(unfair.name, "champion", version)
    with pytest.raises(GateRefusedError):
        registry.set_alias(unfair.name, "challenger", version)
    assert registry.alias(champion.name, "champion") == before


def test_shadow_challenger_drift_and_delayed_labels(champion: lifecycle.Candidate, registry: Registry,
                                                    tmp_path: Path) -> None:  # fmt: skip
    challenger = lifecycle.train_candidate(params={"num_leaves": 31, "learning_rate": 0.08}, note="challenger")
    assert challenger.passed, challenger.reasons
    chal_version = lifecycle.register(challenger, registry, promote="challenger")
    champ_version = registry.alias(champion.name, "champion")
    assert champ_version is not None and chal_version != champ_version

    # live traffic: one simulated day through the real pipeline, decided with the champion, challenger in shadow
    data = tmp_path / "live"
    p = load_profile("fast")
    generate_files(Engine(World(p, p.seed_default + 5, ANCHOR_MS), Window(0, 1, warm_days=10)), data)
    pipelines.run_until_enriched(data)
    harness.reset_topics(["decisions"])
    dsn = profile()["postgres"]["pulse_dsn"]
    dstore.init_db(dsn)
    dstore.reset(dsn)
    run = subprocess.run([sys.executable, "-m", "pulse.cli", "decide", "run", "--group", "ml-shadow",
                          "--instance", "ml-shadow", "--idle-exit", "6", "--model-source", "mlflow"],
                         capture_output=True, text=True, timeout=900, cwd=ROOT,
                         env={**os.environ, "MLFLOW_DISABLE_AGENT_HINT": "1"})  # fmt: skip
    assert run.returncode == 0, run.stderr[-3000:]
    reg = RegistryClient(profile()["registry"]["url"])
    decisions = harness.read_all("decisions", AvroSerde(reg, "decisions", load_schema("decisions")).deserialize)
    scored = [d for d in decisions if d["fraud_score"] is not None]
    assert scored and all(d["model_version"] == champ_version for d in scored)
    assert all(d["challenger_version"] == chal_version and d["challenger_score"] is not None for d in scored)

    thr = float(bootstrap.model_config()["gate"]["fairness"]["threshold"])
    a = np.array([d["fraud_score"] for d in scored])
    b = np.array([d["challenger_score"] for d in scored])
    shadow = {
        "decisions_scored": len(scored), "champion_version": champ_version, "challenger_version": chal_version,
        "score_correlation": float(np.corrcoef(a, b)[0, 1]),
        "pend_by_model_champion": int((a >= thr).sum()), "pend_by_model_challenger": int((b >= thr).sum()),
        "agreement_at_threshold": float(((a >= thr) == (b >= thr)).mean()),
        "mean_abs_score_difference": float(np.abs(a - b).mean()),
    }  # fmt: skip

    store = ModelStore()
    reference = json.loads((store.root / champion.name / champ_version / "reference.json").read_text())
    vectors = [{f["name"]: f["value"] for f in d["features"]} for d in scored]
    drift_report = drift.report(reference, vectors, [float(x) for x in a])

    truth = pq.read_table(data / "ground_truth_admissions.parquet").to_pylist()
    admissions = {t["admission_id"]: t for t in truth}
    gt = pq.read_table(data / "ground_truth_requests.parquet", columns=["request_id", "admission_id"]).to_pylist()
    req_adm = {r["request_id"]: r["admission_id"] for r in gt}
    end = max(int(d["request_event_time"]) for d in scored)
    as_of = [end + k * DAY_MS for k in (0, 30, 60, 90, 120)]
    tracked = performance.track(scored, admissions, req_adm, as_of, 90 * DAY_MS)

    GENERATED.mkdir(parents=True, exist_ok=True)
    report = {"shadow": shadow, "drift": drift_report, "delayed_labels": tracked}
    (GENERATED / "shadow-drift-delayed-labels.json").write_text(json.dumps(report, indent=2, default=str) + "\n")
    assert shadow["agreement_at_threshold"] > 0.8
    assert tracked[0]["labelled"] == 0  # on decision day nothing is known yet
    assert tracked[-1]["coverage"] > tracked[1]["coverage"]  # labels arrive over months
    assert drift_report["score"] is not None
