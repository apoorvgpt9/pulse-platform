"""Replay generated Parquet files into Tier A: Avro events to Kafka, policy versions into Postgres (CDC).

The streams are merged by their simulated delivery time (``_deliver_at``), so the platform sees the same
interleaving the generator planned (up to CDC latency: policy versions travel Postgres -> Debezium -> Kafka).
"""

from __future__ import annotations

import heapq
import json
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from confluent_kafka import Producer

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.common.kafka import producer_config
from pulse.generator.policy_db import PolicyAdminWriter, apply_ddl, copy_rows, reset
from pulse.observability.tracing import Tracing

AVRO_STREAMS = ("preauth.requested", "stay.events", "provider.status", "investigation.outcomes")
# Streams the platform itself produces; only test fixtures write files for them (e.g. stand-in decisions
# before the decision service exists). They replay the same way when a file is present.
FIXTURE_STREAMS = ("decisions",)
META = ("_deliver_at", "_true_time", "_copy", "_key")


def _rows(path: Path, stream: str) -> Iterator[tuple[int, str, int, dict[str, Any]]]:
    pf = pq.ParquetFile(path)
    for batch in pf.iter_batches(batch_size=20_000):
        for i, row in enumerate(batch.to_pylist()):
            yield int(row["_deliver_at"]), stream, i, row


def merged(dirpath: Path, streams: tuple[str, ...]) -> Iterator[tuple[str, dict[str, Any]]]:
    """All rows of the chosen streams in delivery order."""
    its = [_rows(dirpath / f"{s}.parquet", s) for s in streams if (dirpath / f"{s}.parquet").exists()]
    for _t, stream, _i, row in heapq.merge(*its, key=lambda x: (x[0], x[1])):
        yield stream, row


def load_policy_seed(dirpath: Path, dsn: str) -> dict[str, int]:
    apply_ddl(dsn)
    reset(dsn)
    out = {}
    for table in ("policy_versions", "member_versions"):
        f = dirpath / f"{table}_seed.parquet"
        out[table] = 0
        if f.exists():  # in batches: the dev world's seed is about 2.9 million rows
            for b in pq.ParquetFile(f).iter_batches(batch_size=100_000):
                out[table] += copy_rows(dsn, table, b.to_pylist())
    return out


def replay(dirpath: Path, *, speed: float | None = None, streams: tuple[str, ...] | None = None) -> dict[str, Any]:
    """Send every row of ``dirpath`` to Kafka / Postgres in delivery order; ``speed`` = sim seconds per wall second."""
    cfg = profile()
    reg = RegistryClient(cfg["registry"]["url"])
    chosen = streams or (*AVRO_STREAMS, "policy.changes")
    sers = {s: AvroSerde(reg, s, load_schema(s)) for s in chosen if s in AVRO_STREAMS + FIXTURE_STREAMS}
    producer = Producer(producer_config("pulse-replay"))
    tracing = Tracing("pulse-hospital-gateway")  # root span per request when tracing is configured
    writer = PolicyAdminWriter(cfg["postgres"]["policy_admin_dsn"]) if "policy.changes" in chosen else None
    sent: Counter[str] = Counter()
    t_wall0 = time.monotonic()
    t_sim0: int | None = None
    for stream, row in merged(dirpath, chosen):
        if speed and t_sim0 is None:
            t_sim0 = int(row["_deliver_at"])
        if speed and t_sim0 is not None:
            due = t_wall0 + (int(row["_deliver_at"]) - t_sim0) / 1000.0 / speed
            delay = due - time.monotonic()
            if delay > 0.002:
                time.sleep(delay)
        if stream == "policy.changes":
            assert writer is not None
            r = json.loads(row["row"]) if isinstance(row["row"], str) else row["row"]
            writer.insert(str(row["table"]), r)
        else:
            value = {k: v for k, v in row.items() if k not in META}
            tid = str(value.get("trace_id") or "")
            headers: list[tuple[str, str | bytes | None]] | None = None
            if len(tid) == 32:  # as the generator's live sink: W3C trace context in the header (ADR 0018)
                headers = [
                    ("traceparent", Tracing.root_header(tid).encode()),
                    ("pulse-copy", str(row["_copy"]).encode()),
                ]
                if stream == "preauth.requested" and int(row["_copy"]) == 0:
                    now = time.time_ns()
                    attrs = {
                        "pulse.request_id": str(value["request_id"]),
                        "pulse.hospital_id": str(value["hospital_id"]),
                    }
                    tracing.root("hospital.submit", tid, now, now + 100_000, attrs)
            while True:
                try:
                    producer.produce(stream, key=str(row["_key"]).encode(), value=sers[stream].serialize(value),
                                     headers=headers)  # fmt: skip
                    break
                except BufferError:
                    producer.poll(0.01)
            if sent[stream] % 5000 == 0:
                producer.poll(0)
        sent[stream] += 1
    remaining = producer.flush(60)
    tracing.shutdown()
    if writer:
        writer.close()
    return {"sent": dict(sent), "unflushed": remaining, "seconds": round(time.monotonic() - t_wall0, 1)}
