"""The bootstrap fraud model (Phase 5): a deterministic LightGBM trained on offline point-in-time features.

Phase 6 replaces this with the governed lifecycle (training on the offline store with label delay, an approval
gate, MLflow). Until then the decision service needs *a* model whose scores are reproducible: features come
from the offline reference (src/pulse/features/offline.py) over a generated dataset, with the generator's
delivery time standing in for Kafka ingest time, and labels from the ground truth (planted fraud patterns).
Training is single-threaded and seeded: the same dataset and seed give the same model bytes (same SHA-256).
"""

from __future__ import annotations

import zlib
from pathlib import Path
from typing import Any

import lightgbm as lgb
import numpy as np
import pyarrow.parquet as pq
import yaml
from sklearn.metrics import average_precision_score, roc_auc_score

from pulse.decision.model import ModelMeta, ModelStore
from pulse.features import definitions, offline
from pulse.replay.reference import temporal_reference

MODEL_CONFIG = Path(__file__).resolve().parents[3] / "config" / "models" / "fraud.yaml"
ANCHOR_MS = 1_793_557_800_000  # 2026-11-02 00:00 IST, the anchor the tests use (a Monday)


def model_config(path: Path = MODEL_CONFIG) -> dict[str, Any]:
    return dict(yaml.safe_load(path.read_text()))


Vectors = tuple[list[str], list[dict[str, Any]], list[int], list[int]]


def offline_vectors(dataset: Path, fs: definitions.FeatureSet) -> Vectors:
    """(request ids, feature vectors, labels, event times) for every de-duplicated request of a dataset."""
    joined = temporal_reference(dataset)
    truth = {r["request_id"]: r for r in pq.read_table(dataset / "ground_truth_requests.parquet").to_pylist()}
    rows = sorted(pq.read_table(dataset / "preauth.requested.parquet").to_pylist(), key=lambda r: r["_deliver_at"])
    seen: set[str] = set()
    offsets: dict[int, int] = {}
    validated = []
    for r in rows:
        if r["request_id"] in seen or r["request_id"] not in joined:
            continue
        seen.add(r["request_id"])
        part = zlib.crc32(str(r["member_token"]).encode()) % 12
        off = offsets.get(part, 0)
        offsets[part] = off + 1
        rec = {k: v for k, v in r.items() if not k.startswith("_")} | joined[r["request_id"]]
        rec |= {"_timestamp": int(r["_deliver_at"]), "_partition": part, "_offset": off}
        validated.append(offline.to_rec("preauth.validated", rec, fs))
    stays = []
    for i, r in enumerate(pq.read_table(dataset / "stay.events.parquet").to_pylist()):
        if r["event_type"] != "INTERIM_BILL":  # the only stay events a request-time feature reads
            continue
        rec = {k: v for k, v in r.items() if not k.startswith("_")}
        rec |= {"_timestamp": int(r["_deliver_at"]), "_partition": zlib.crc32(str(r["member_token"]).encode()) % 12,
                "_offset": i}  # fmt: skip
        stays.append(offline.to_rec("stay.events", rec, fs))
    ref = offline.compute(fs, validated, stays, [])
    ids = sorted(ref.vectors, key=lambda rid: (truth[rid]["event_time"], rid))
    vectors = []
    for rid in ids:
        v = dict(ref.vectors[rid])
        for f in fs.features:  # derived features from the offline exact median (no sketch offline)
            if f.agg == "median":
                vals = ref.windows[rid][f.name]
                v[f.name] = float(np.median(vals)) * f.scale if vals else None
        for f in fs.features:
            if f.entity == "derived":
                v[f.name] = offline.derived_feature(f, v)
        vectors.append(v)
    labels = [int(bool(truth[rid]["is_fraud"])) for rid in ids]
    times = [int(truth[rid]["event_time"]) for rid in ids]
    return ids, vectors, labels, times


def train(dataset: Path, store: ModelStore | None = None, config: dict[str, Any] | None = None) -> ModelMeta:
    cfg = config or model_config()
    fs = definitions.load()
    _ids, vectors, labels, times = offline_vectors(dataset, fs)
    feats = list(cfg["features"])
    x = np.array([[np.nan if v.get(f) is None else float(v[f]) for f in feats] for v in vectors], dtype=np.float64)
    y = np.array(labels, dtype=np.int32)
    # time-ordered split: the last `holdout_fraction` of requests (by event time) is never trained on
    cut = int(len(y) * (1 - float(cfg["holdout_fraction"])))
    params = dict(cfg["params"]) | {"num_threads": 1, "deterministic": True, "force_row_wise": True, "verbose": -1}
    booster = lgb.train(params, lgb.Dataset(x[:cut], y[:cut], feature_name=feats), num_boost_round=int(cfg["rounds"]))
    p = booster.predict(x[cut:], num_threads=1)
    metrics = {
        "rows_train": cut, "rows_holdout": len(y) - cut, "fraud_rate_train": float(y[:cut].mean()),
        "roc_auc_holdout": float(roc_auc_score(y[cut:], p)) if 0 < y[cut:].sum() < len(p) else None,
        "pr_auc_holdout": float(average_precision_score(y[cut:], p)) if y[cut:].sum() else None,
        "holdout_from_event_time": times[cut] if cut < len(times) else None,
    }  # fmt: skip
    st = store or ModelStore()
    meta = st.save(cfg["name"], booster.model_to_string(), feats, params, metrics)
    if st.champion(cfg["name"]) is None:
        st.set_champion(cfg["name"], meta.version)
    return meta
