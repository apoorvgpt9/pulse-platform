"""Live windows for load tests (B1, B2): the generator's world produced to Kafka at a target rate, with the
world's policies seeded first so the temporal join knows every member (PLAN.md Phase 13).

The `pulse generate kafka` command builds the same engine; here the policy seed for that exact world is also
written (``write_policy_seed``) so ``pipelines.run_until_enriched`` can load it and wait for its CDC snapshot
before traffic starts.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Producer

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.generator.cli import live_anchor_ms
from pulse.generator.engine import Engine, Window
from pulse.generator.profile import load_profile
from pulse.generator.sinks import KafkaSink
from pulse.generator.world import World
from pulse.observability.tracing import Tracing

STREAMS = ("preauth.requested", "stay.events", "provider.status", "investigation.outcomes")


def live_engine(profile_name: str, minutes: float, *, intensity: float, flat_peak: bool, seed: int | None = None,
                warm_days: int = 10) -> Engine:  # fmt: skip
    """The engine `pulse generate kafka` would run now: event times on the wall clock."""
    p = load_profile(profile_name)
    now_ms = int(time.time() * 1000)
    world = World(p, seed if seed is not None else p.seed_default, live_anchor_ms())
    start_day = (now_ms - world.anchor_ms) // 86_400_000
    end_ms = now_ms + int(minutes * 60_000)
    window = Window(int(start_day), int((end_ms - world.anchor_ms) // 86_400_000 - start_day + 1), warm_days,
                    start_ms=now_ms, end_ms=end_ms, intensity=intensity, flat_peak=flat_peak)  # fmt: skip
    return Engine(world, window)


def write_policy_seed(engine: Engine, out_dir: Path, batch: int = 100_000) -> dict[str, int]:
    """The policy and member versions known when the window starts (what `generate_files` writes as seeds),
    streamed to Parquet in batches: the dev world has about 2.9 million rows, too many to hold as dicts."""
    out_dir.mkdir(parents=True, exist_ok=True)
    writers: dict[str, pq.ParquetWriter] = {}
    buffers: dict[str, list[dict[str, Any]]] = {"policy_versions": [], "member_versions": []}
    counts = dict.fromkeys(buffers, 0)

    def flush(table: str) -> None:
        rows = buffers[table]
        if not rows:
            return
        t = pa.Table.from_pylist(rows)
        if table not in writers:
            writers[table] = pq.ParquetWriter(out_dir / f"{table}_seed.parquet", t.schema, compression="zstd")
        writers[table].write_table(t.cast(writers[table].schema))
        counts[table] += len(rows)
        buffers[table] = []

    for table, row in engine.admin.seed_rows(until_ms=engine.start_ms):
        buffers[table].append(row)
        if len(buffers[table]) >= batch:
            flush(table)
    for table in buffers:
        flush(table)
    for w in writers.values():
        w.close()
    return counts


def produce(engine: Engine, *, speed: float = 1.0, traced: bool = True) -> dict[str, Any]:
    """Run the live window to Kafka (paced, rebased to the moment the first message is ready)."""
    cfg = profile()
    reg = RegistryClient(cfg["registry"]["url"])
    sers = {s: AvroSerde(reg, s, load_schema(s)).serialize for s in STREAMS}
    producer = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap"], "acks": "all", "enable.idempotence": True,
                         "linger.ms": 5, "compression.type": "lz4", "client.id": "pulse-generator"})  # fmt: skip
    tracing = Tracing("pulse-hospital-gateway") if traced else None
    sink = KafkaSink(producer, sers, tracing=tracing)
    t0 = time.monotonic()
    result = asyncio.run(sink.run(engine.messages(), speed, origin_ms=engine.start_ms, rebase=True))
    result["wall_seconds_including_warmup"] = round(time.monotonic() - t0, 1)
    if tracing is not None:
        tracing.shutdown()
    return result
