"""Spike 5: Feast with Valkey as the online store (Feast's Redis store speaks the same protocol).

Push a feature row through a PushSource, then read it back with get_online_features, and look at what
Feast actually wrote into Valkey. Also measures online read latency, which matters for B1.
"""

from __future__ import annotations

import time
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pytest

from .conftest import record

pytestmark = [pytest.mark.integration, pytest.mark.spike]

feast = pytest.importorskip("feast")
valkey = pytest.importorskip("valkey")


def test_feast_push_then_read_from_valkey(tmp_path: Path) -> None:
    from feast import Entity, FeatureStore, FeatureView, Field, FileSource, PushSource
    from feast.data_source import PushMode
    from feast.types import Float64, Int64

    vk = valkey.Valkey(host="localhost", port=6379)
    try:
        vk.ping()
    except Exception as exc:  # pragma: no cover
        pytest.skip(f"Valkey not reachable: {exc}")

    (tmp_path / "data").mkdir()
    (tmp_path / "feature_store.yaml").write_text(
        """
project: pulse_spike
registry: data/registry.db
provider: local
online_store:
  type: redis
  connection_string: "localhost:6379,db=3"
offline_store:
  type: file
entity_key_serialization_version: 3
"""
    )
    seed = pd.DataFrame(
        {
            "member_token": ["m-0"],
            "admissions_30d": [0],
            "estimate_ratio": [1.0],
            "event_timestamp": [pd.Timestamp("2026-01-01", tz="UTC")],
        }
    )
    seed.to_parquet(tmp_path / "data" / "member.parquet")

    member = Entity(name="member", join_keys=["member_token"])
    batch = FileSource(path=str(tmp_path / "data" / "member.parquet"), timestamp_field="event_timestamp")
    push = PushSource(name="member_push", batch_source=batch)
    fv = FeatureView(
        name="member_features",
        entities=[member],
        ttl=timedelta(days=400),
        schema=[Field(name="admissions_30d", dtype=Int64), Field(name="estimate_ratio", dtype=Float64)],
        source=push,
        online=True,
    )
    store = FeatureStore(repo_path=str(tmp_path))
    store.apply([member, push, fv])
    vk.select(3) if hasattr(vk, "select") else None
    valkey.Valkey(host="localhost", port=6379, db=3).flushdb()

    now = pd.Timestamp.now(tz="UTC")
    rows = pd.DataFrame(
        {
            "member_token": ["m-1", "m-2"],
            "admissions_30d": [3, 7],
            "estimate_ratio": [1.25, 2.5],
            "event_timestamp": [now, now],
        }
    )
    t0 = time.perf_counter()
    store.push("member_push", rows, to=PushMode.ONLINE)
    push_ms = (time.perf_counter() - t0) * 1000

    lat: list[float] = []
    out: dict[str, list[object]] = {}
    for _ in range(50):
        t1 = time.perf_counter()
        out = store.get_online_features(
            features=["member_features:admissions_30d", "member_features:estimate_ratio"],
            entity_rows=[{"member_token": "m-1"}, {"member_token": "m-2"}, {"member_token": "m-missing"}],
        ).to_dict()
        lat.append((time.perf_counter() - t1) * 1000)
    lat.sort()

    keys = valkey.Valkey(host="localhost", port=6379, db=3).keys("*")
    assert out["admissions_30d"] == [3, 7, None]
    assert out["estimate_ratio"] == [1.25, 2.5, None]
    record(
        "spike5-feast-valkey",
        {
            "feast_version": feast.__version__,
            "online_store": "redis protocol -> valkey-server (Tier A apt build)",
            "values_read_back": out,
            "valkey_keys_written": len(keys),
            "valkey_key_example_bytes": len(keys[0]) if keys else 0,
            "push_ms": round(push_ms, 2),
            "get_online_features_p50_ms": round(lat[len(lat) // 2], 2),
            "get_online_features_p99_ms": round(lat[int(len(lat) * 0.99) - 1], 2),
            "result": "PASS",
        },
    )
