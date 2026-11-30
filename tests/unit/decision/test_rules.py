"""The hard rules reproduce the generator's ground truth, and scoring is deterministic (S7 at unit level)."""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from pulse.decision import rules
from pulse.decision.model import ModelStore, Scorer
from pulse.generator.engine import Engine, Window
from pulse.generator.sinks import generate_files
from pulse.generator.world import World
from pulse.replay.reference import temporal_reference
from tests.conftest import ANCHOR_MS, tiny_profile


@pytest.fixture(scope="module")
def dataset(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("rules")
    p = tiny_profile()
    generate_files(Engine(World(p, 7, ANCHOR_MS), Window(0, 3, warm_days=40)), out)
    return out


def test_eligibility_equals_the_generators_ground_truth(dataset: Path) -> None:
    rs = rules.load()
    joined = temporal_reference(dataset)
    truth = {r["request_id"]: r for r in pq.read_table(dataset / "ground_truth_requests.parquet").to_pylist()}
    seen: set[str] = set()
    checked = 0
    outcomes: dict[str, int] = {}
    for r in pq.read_table(dataset / "preauth.requested.parquet").to_pylist():
        rid = r["request_id"]
        if rid in seen or rid not in joined:
            continue
        seen.add(rid)
        v = {k: x for k, x in r.items() if not k.startswith("_")} | joined[rid]
        got = rules.evaluate(rs, v).eligibility
        assert got == truth[rid]["expected_rule_outcome"], (rid, got, truth[rid])
        outcomes[got] = outcomes.get(got, 0) + 1
        checked += 1
    assert checked == len(truth)
    assert outcomes.get("ELIGIBLE", 0) > 0 and len(outcomes) >= 2, outcomes  # the rejects are exercised too


def test_rules_catalog_mirrors_the_generator() -> None:
    from pulse.generator import catalog

    rs = rules.load()
    assert rs.initial_waiting_days == catalog.INITIAL_WAITING_DAYS
    assert rs.ped_waiting_months == catalog.PED_WAITING_MONTHS
    for d in catalog.DIAGNOSES:
        assert rs.diagnoses[d.code].get("accident", False) == d.accident
        assert rs.diagnoses[d.code].get("chronic", False) == d.chronic
    for p in catalog.PROCEDURES:
        assert rs.procedures[p.code].get("specific_waiting_months", 0) == p.specific_waiting_months
        assert rs.procedures[p.code].get("sublimit_inr") == p.sublimit_inr


def test_scoring_is_deterministic_and_explains_itself(tmp_path: Path) -> None:
    import lightgbm as lgb
    import numpy as np

    rng = np.random.default_rng(3)
    x = rng.normal(size=(400, 3))
    y = (x[:, 0] + 0.5 * x[:, 1] > 0.8).astype(int)
    params = {"objective": "binary", "num_threads": 1, "deterministic": True, "seed": 1, "verbose": -1}
    text = lgb.train(params, lgb.Dataset(x, y, feature_name=["a", "b", "c"]), 20).model_to_string()
    store = ModelStore(tmp_path)
    meta = store.save("m", text, ["a", "b", "c"], params, {})
    assert store.save("m", text, ["a", "b", "c"], params, {}).version == meta.version  # same bytes, same version
    vec = {"a": 1.2, "b": None, "c": -0.3}
    s1, top1 = Scorer(store, "m", meta.version).score(vec)
    s2, top2 = Scorer(store, "m", meta.version).score(vec)  # a fresh load of the same bytes
    assert s1 == s2 and top1 == top2  # bit-identical
    assert top1[0][0] == "a"
    (tmp_path / "m" / meta.version / "model.txt").write_text(text.replace("a", "a", 1) + "\n")
    with pytest.raises(ValueError, match="SHA-256"):
        Scorer(store, "m", meta.version)
