"""Where generated messages go: Parquet files (offline tests) or Kafka at a target rate (asyncio)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections import Counter
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import structlog

from pulse.generator import catalog
from pulse.generator.engine import STREAMS, Engine, GroundTruth, Message

log = structlog.get_logger(__name__)

META = ("_deliver_at", "_true_time", "_copy", "_key")
# Absolute-time fields per stream (shifted together when a live window is rebased to the wall clock).
TIME_FIELDS: dict[str, tuple[str, ...]] = {
    "preauth.requested": ("event_time",),
    "stay.events": ("event_time",),
    "provider.status": ("effective_from", "event_time"),
    "investigation.outcomes": ("event_time",),
}
TRUTH_TIME_FIELDS = ("event_time", "true_time", "first_deliver_at")


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class ParquetSink:
    """One Parquet file per stream, rows in delivery order, plus metadata columns.

    ``policy.changes`` rows keep the database row as a JSON string (it is a Debezium-like change record).
    """

    def __init__(self, out_dir: Path, batch_rows: int = 50_000) -> None:
        self.out = out_dir
        self.out.mkdir(parents=True, exist_ok=True)
        self.batch_rows = batch_rows
        self.buffers: dict[str, list[dict[str, Any]]] = {s: [] for s in STREAMS}
        self.writers: dict[str, pq.ParquetWriter] = {}
        self.counts: Counter[str] = Counter()

    def write(self, m: Message) -> None:
        row = dict(m.value)
        if m.stream == "policy.changes":
            row["row"] = json.dumps(row["row"], sort_keys=True)
        row.update({"_deliver_at": m.deliver_at, "_true_time": m.true_time, "_copy": m.copy, "_key": m.key})
        buf = self.buffers[m.stream]
        buf.append(row)
        self.counts[m.stream] += 1
        if len(buf) >= self.batch_rows:
            self._flush(m.stream)

    def _flush(self, stream: str) -> None:
        buf = self.buffers[stream]
        if not buf:
            return
        table = pa.Table.from_pylist(buf)
        if stream not in self.writers:
            self.writers[stream] = pq.ParquetWriter(self.out / f"{stream}.parquet", table.schema, compression="zstd")
        self.writers[stream].write_table(table.cast(self.writers[stream].schema))
        buf.clear()

    def close(self) -> dict[str, int]:
        for s in STREAMS:
            self._flush(s)
        for w in self.writers.values():
            w.close()
        return dict(self.counts)


def write_table(path: Path, rows: Iterable[dict[str, Any]]) -> int:
    rows = list(rows)
    if rows:
        pq.write_table(pa.Table.from_pylist(rows), path, compression="zstd")
    return len(rows)


def generate_files(engine: Engine, out_dir: Path, *, seeds: bool = True) -> dict[str, Any]:
    """Run the engine to completion into ``out_dir`` and write ground truth, seeds and a manifest."""
    t0 = time.monotonic()
    sink = ParquetSink(out_dir)
    for m in engine.messages():
        sink.write(m)
    counts = sink.close()
    truth: GroundTruth = engine.truth
    n_req = write_table(out_dir / "ground_truth_requests.parquet", truth.requests.values())
    with_requests = {r["admission_id"] for r in truth.requests.values()}
    n_adm = write_table(
        out_dir / "ground_truth_admissions.parquet",
        (a for a in truth.admissions.values() if a["admission_id"] in with_requests),
    )
    seed_counts: dict[str, int] = {}
    if seeds:
        pol: list[dict[str, Any]] = []
        mem: list[dict[str, Any]] = []
        for table, row in engine.admin.seed_rows(until_ms=engine.start_ms):
            (pol if table == "policy_versions" else mem).append(row)
        seed_counts["policy_versions_seed"] = write_table(out_dir / "policy_versions_seed.parquet", pol)
        seed_counts["member_versions_seed"] = write_table(out_dir / "member_versions_seed.parquet", mem)
        hospitals = [
            {"hospital_id": engine.w.hospital_id(h), "name": engine.w.hospital_name(h),
             "city": _city(engine, h), "bad_actor_truth": bool(engine.w.hospital_bad[h])}
            for h in range(engine.w.profile.hospitals)
        ]  # fmt: skip
        seed_counts["hospitals"] = write_table(out_dir / "hospitals.parquet", hospitals)
    elapsed = time.monotonic() - t0
    manifest = {
        "profile": engine.w.profile.name,
        "seed": engine.w.seed,
        "anchor_ms": engine.w.anchor_ms,
        "window": {
            "start_day": engine.window.start_day,
            "days": engine.window.days,
            "warm_days": engine.window.warm_days,
        },
        "start_ms": engine.start_ms,
        "end_ms": engine.end_ms,
        "counts": counts,
        "ground_truth": {"requests": n_req, "admissions": n_adm},
        "seeds": seed_counts,
        "generation_seconds": round(elapsed, 2),
        "messages_per_second": round(sum(counts.values()) / elapsed) if elapsed else None,
        "files": {p.name: _sha256(p) for p in sorted(out_dir.glob("*.parquet"))},
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def _city(engine: Engine, h: int) -> str:
    return catalog.CITIES[int(engine.w.hospital_city[h])].name


# ----------------------------------------------------------------------------- Kafka
class KafkaSink:
    """Produce messages to Kafka as Avro (Confluent wire format), paced to their delivery times.

    ``speed`` maps simulated delivery time to wall time (1.0 = real time). ``speed=None`` means as fast as
    possible (backfills). Pacing runs in an asyncio loop; confluent-kafka's producer is non-blocking and its
    delivery callbacks are served by ``poll(0)`` on every iteration.
    """

    def __init__(self, producer: Any, serialisers: dict[str, Any], topic_map: dict[str, str] | None = None,
                 tracing: Any = None) -> None:  # fmt: skip
        self.tracing = tracing  # pulse.observability.tracing.Tracing: a root span per request (Phase 10)
        self.offset_ms = 0  # set by rebase(): wall clock minus planned delivery time of the first message
        self.p = producer
        self.ser = serialisers
        self.topics = topic_map or {}
        self.sent: Counter[str] = Counter()
        self.failed: Counter[str] = Counter()
        self.lag_ms: list[float] = []  # how late each send was vs its schedule (generator health)
        self.timeline: Counter[int] = Counter()  # messages handed to the producer per wall-clock second

    def _shift(self, m: Message) -> Message:
        v = dict(m.value)
        for f in TIME_FIELDS.get(m.stream, ()):
            if v.get(f) is not None:
                v[f] = int(v[f]) + self.offset_ms
        return Message(m.deliver_at + self.offset_ms, m.stream, m.key, v, m.true_time + self.offset_ms, m.copy, m.meta)

    def shift_truth(self, rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for r in rows:
            r2 = dict(r)
            for f in TRUTH_TIME_FIELDS:
                if r2.get(f) is not None:
                    r2[f] = int(r2[f]) + self.offset_ms
            out.append(r2)
        return out

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self.failed[msg.topic()] += 1

    def _produce(self, m: Message) -> None:
        topic = self.topics.get(m.stream, m.stream)
        value = self.ser[m.stream](m.value, topic)
        tid = str(m.value.get("trace_id", ""))
        headers = (
            [("traceparent", f"00-{tid}-{tid[:16]}-01".encode()), ("pulse-copy", str(m.copy).encode())] if tid else None
        )
        if self.tracing is not None and m.stream == "preauth.requested" and m.copy == 0 and len(tid) == 32:
            now = time.time_ns()
            self.tracing.root("hospital.submit", tid, now, now + 100_000,
                              {"pulse.request_id": str(m.value.get("request_id"))})  # fmt: skip
        while True:
            try:
                self.p.produce(topic, key=m.key.encode(), value=value, headers=headers, on_delivery=self._on_delivery)
                break
            except BufferError:
                self.p.poll(0.005)
        self.sent[m.stream] += 1

    async def run(
        self,
        messages: Iterator[Message],
        speed: float | None,
        origin_ms: int,
        report_every_s: float = 10.0,
        *,
        rebase: bool = False,
    ) -> dict[str, Any]:
        """Send messages paced to ``deliver_at``.

        With ``rebase=True`` (live mode) the clock starts when the first message is *ready*, not when the
        command started: warm-up can take minutes at high intensity, and a window planned for "now" would
        otherwise be overdue on arrival. Every absolute time is shifted by the same offset, so all
        relationships (skew, lateness, ordering, SLA deadlines) are preserved.
        """
        wall0 = time.monotonic()
        last_report = wall0
        n = 0
        first = True
        for m in messages:
            if m.stream not in self.ser:
                continue
            if first:
                first = False
                if rebase:
                    self.offset_ms = int(time.time() * 1000) - origin_ms
                wall0 = time.monotonic()
                last_report = wall0
            msg = self._shift(m) if self.offset_ms else m
            if speed:
                due = wall0 + (msg.deliver_at - self.offset_ms - origin_ms) / 1000.0 / speed
                delay = due - time.monotonic()
                if delay > 0.002:
                    await asyncio.sleep(delay)
                elif delay < -0.001:
                    self.lag_ms.append(-delay * 1000)
            self._produce(msg)
            n += 1
            self.timeline[int(time.monotonic() - wall0)] += 1
            if n % 500 == 0:
                self.p.poll(0)
                await asyncio.sleep(0)
            now = time.monotonic()
            if now - last_report >= report_every_s:
                log.info("generator.progress", sent=dict(self.sent), rate=round(n / (now - wall0)))
                last_report = now
        remaining = self.p.flush(60)
        elapsed = time.monotonic() - wall0
        lag = sorted(self.lag_ms)
        return {
            "sent": dict(self.sent),
            "failed": dict(self.failed),
            "unflushed": remaining,
            "elapsed_s": round(elapsed, 2),
            "rate_per_s": round(n / elapsed, 1) if elapsed else None,
            "behind_schedule_p99_ms": round(lag[int(len(lag) * 0.99) - 1], 1) if len(lag) > 100 else 0.0,
            "behind_schedule_count": len(lag),
            "timeline_per_second": [self.timeline.get(i, 0) for i in range(int(elapsed) + 1)],
            "rebase_offset_ms": self.offset_ms,
        }
