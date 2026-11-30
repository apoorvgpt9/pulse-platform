"""Phase 0 micro-benchmarks (PLAN.md rule 18). Results go to docs/_generated/bench/*.json.

    python tests/load/micro_bench.py kafka-throughput
    python tests/load/micro_bench.py kafka-latency --rate 2000
    python tests/load/micro_bench.py flink-latency --rate 500 --guarantee at-least-once
    python tests/load/micro_bench.py flink-latency --rate 500 --guarantee exactly-once --checkpoint-ms 1000

Latency uses CLOCK_MONOTONIC on one host (Python's monotonic clock and Java's System.nanoTime both read
it on Linux), so sender and receiver stamps are directly comparable.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import threading
import time
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "docs" / "_generated" / "bench"
BOOT = os.environ.get("PULSE_KAFKA_BOOTSTRAP", "localhost:9092")
FLINK_REST = os.environ.get("PULSE_FLINK_REST", "http://localhost:8090")


def _pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    if not xs:
        return float("nan")
    k = max(0, min(len(xs) - 1, round(p / 100 * (len(xs) - 1))))
    return xs[k]


WARMUP_FRACTION = 0.07  # the first ~2 s of a 30 s run: JIT warm-up, partition discovery, first fetches


def _steady(xs: list[float]) -> list[float]:
    """Drop the warm-up prefix (samples are in arrival order)."""
    return xs[int(len(xs) * WARMUP_FRACTION) :]


def _summary(xs: list[float]) -> dict[str, float]:
    xs = _steady(xs)
    return {
        "count": len(xs),
        "warmup_excluded_fraction": WARMUP_FRACTION,
        "p50_ms": round(_pct(xs, 50), 3),
        "p95_ms": round(_pct(xs, 95), 3),
        "p99_ms": round(_pct(xs, 99), 3),
        "max_ms": round(max(xs), 3) if xs else float("nan"),
        "mean_ms": round(statistics.fmean(xs), 3) if xs else float("nan"),
    }


def _topic(admin: AdminClient, name: str, partitions: int) -> None:
    fs = admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
    for f in fs.values():
        f.result()


def _save(name: str, data: dict[str, Any]) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    data = {"benchmark": name, "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **data}
    (OUT / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n")
    print(json.dumps(data, indent=2))


def kafka_throughput(n: int, size: int, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": BOOT})
    topic = f"bench.tput.{uuid.uuid4().hex[:8]}"
    _topic(admin, topic, partitions)
    p = Producer(
        {
            "bootstrap.servers": BOOT,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "batch.size": 262144,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 1_000_000,
        }
    )
    payload = os.urandom(size // 2).hex().encode()[:size]
    t0 = time.perf_counter()
    for i in range(n):
        while True:
            try:
                p.produce(topic, key=str(i % 10_000).encode(), value=payload)
                break
            except BufferError:
                p.poll(0.01)
        if i % 10_000 == 0:
            p.poll(0)
    p.flush(120)
    prod_s = time.perf_counter() - t0

    c = Consumer(
        {
            "bootstrap.servers": BOOT,
            "group.id": f"bench-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.min.bytes": 1_000_000,
        }
    )
    c.subscribe([topic])
    got = 0
    t1 = None
    while got < n:
        msgs = c.consume(10_000, timeout=5)
        if not msgs:
            continue
        if t1 is None:
            t1 = time.perf_counter()
        got += len(msgs)
    cons_s = time.perf_counter() - (t1 or time.perf_counter())
    c.close()
    admin.delete_topics([topic])
    _save(
        "kafka-throughput-python",
        {
            "messages": n,
            "message_bytes": size,
            "partitions": partitions,
            "producer_config": "acks=all, idempotent, linger.ms=5, lz4",
            "producer_msgs_per_s": round(n / prod_s),
            "producer_mb_per_s": round(n * size / prod_s / 1e6, 1),
            "consumer_msgs_per_s": round(n / cons_s),
            "consumer_mb_per_s": round(n * size / cons_s / 1e6, 1),
        },
    )


def _paced_produce(p: Producer, topic: str, rate: int, seconds: float, stop: threading.Event) -> int:
    interval = 1.0 / rate
    start = time.perf_counter()
    i = 0
    while not stop.is_set() and time.perf_counter() - start < seconds:
        target = start + i * interval
        now = time.perf_counter()
        if target > now:
            time.sleep(min(target - now, 0.005))
            continue
        p.produce(topic, key=str(i % 997).encode(), value=f"{i},{time.monotonic_ns() // 1000}".encode())
        i += 1
        p.poll(0)
    p.flush(30)
    return i


def kafka_latency(rate: int, seconds: float) -> None:
    admin = AdminClient({"bootstrap.servers": BOOT})
    topic = f"bench.lat.{uuid.uuid4().hex[:8]}"
    _topic(admin, topic, 6)
    c = Consumer(
        {
            "bootstrap.servers": BOOT,
            "group.id": f"bench-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "fetch.wait.max.ms": 5,
            "enable.auto.commit": False,
        }
    )
    c.subscribe([topic])
    c.consume(1, timeout=3)  # join the group before producing
    p = Producer({"bootstrap.servers": BOOT, "acks": "all", "enable.idempotence": True, "linger.ms": 1})
    stop = threading.Event()
    sent: list[int] = []
    th = threading.Thread(target=lambda: sent.append(_paced_produce(p, topic, rate, seconds, stop)))
    th.start()
    lats: list[float] = []
    deadline = time.monotonic() + seconds + 15
    while time.monotonic() < deadline:
        for m in c.consume(200, timeout=0.005):
            if m.error():
                continue
            now_us = time.monotonic_ns() // 1000
            _, sent_us = (m.value() or b"").decode().split(",")
            lats.append((now_us - int(sent_us)) / 1000)
        if not th.is_alive() and sent and len(lats) >= sent[0]:
            break
    th.join()
    c.close()
    admin.delete_topics([topic])
    _save(
        f"kafka-latency-{rate}",
        {"rate_per_s": rate, "seconds": seconds, "sent": sent[0], "received": len(lats), **_summary(lats)},
    )


def _flink(method: str, path: str, body: dict[str, Any] | None = None) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(FLINK_REST + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=60) as r:
        raw = r.read()
    return json.loads(raw) if raw else None


def flink_latency(rate: int, seconds: float, guarantee: str, checkpoint_ms: int) -> None:
    admin = AdminClient({"bootstrap.servers": BOOT})
    tag = uuid.uuid4().hex[:8]
    t_in, t_out = f"bench.in.{tag}", f"bench.out.{tag}"
    _topic(admin, t_in, 2)
    _topic(admin, t_out, 2)
    jar = ROOT / "flink" / "spikes" / "build" / "libs" / "spikes-0.1.0.jar"
    flink_bin = ROOT / ".tools" / "flink" / "bin" / "flink"
    args = [
        str(flink_bin), "run", "-d", "-m", FLINK_REST.replace("http://", ""),
        "-c", "io.pulse.flink.spikes.LatencyProbeJob", str(jar),
        "--bootstrap", BOOT, "--in", t_in, "--out", t_out, "--guarantee", guarantee,
        "--checkpoint-ms", str(checkpoint_ms),
    ]  # fmt: skip
    out = subprocess.run(args, capture_output=True, text=True, check=True).stdout
    job_id = next(w for w in out.split() if len(w) == 32 and all(ch in "0123456789abcdef" for ch in w))
    # wait for RUNNING
    for _ in range(60):
        st = _flink("GET", f"/jobs/{job_id}")["state"]
        if st == "RUNNING":
            break
        time.sleep(1)
    time.sleep(5)  # let the Kafka source discover partitions
    c = Consumer(
        {
            "bootstrap.servers": BOOT,
            "group.id": f"bench-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "fetch.wait.max.ms": 5,
            "isolation.level": "read_committed",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([t_out])
    c.consume(1, timeout=3)
    p = Producer({"bootstrap.servers": BOOT, "acks": "all", "enable.idempotence": True, "linger.ms": 1})
    stop = threading.Event()
    sent: list[int] = []
    th = threading.Thread(target=lambda: sent.append(_paced_produce(p, t_in, rate, seconds, stop)))
    th.start()
    total: list[float] = []
    into_flink: list[float] = []
    deadline = time.monotonic() + seconds + 30
    while time.monotonic() < deadline:
        for m in c.consume(200, timeout=0.005):
            if m.error():
                continue
            now_us = time.monotonic_ns() // 1000
            _, sent_us, flink_us, _wall = (m.value() or b"").decode().split(",")
            total.append((now_us - int(sent_us)) / 1000)
            into_flink.append((int(flink_us) - int(sent_us)) / 1000)
        if not th.is_alive() and sent and len(total) >= sent[0]:
            break
    th.join()
    c.close()
    _flink("PATCH", f"/jobs/{job_id}?mode=cancel")
    admin.delete_topics([t_in, t_out])
    name = f"flink-latency-{guarantee}-{rate}" + (f"-cp{checkpoint_ms}" if guarantee == "exactly-once" else "")
    _save(
        name,
        {
            "rate_per_s": rate,
            "seconds": seconds,
            "guarantee": guarantee,
            "checkpoint_ms": checkpoint_ms if guarantee == "exactly-once" else None,
            "sent": sent[0],
            "received": len(total),
            "end_to_end": _summary(total),
            "producer_to_flink_operator": _summary(into_flink),
        },
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("kafka-throughput")
    a.add_argument("--n", type=int, default=300_000)
    a.add_argument("--size", type=int, default=400)
    a.add_argument("--partitions", type=int, default=6)
    b = sub.add_parser("kafka-latency")
    b.add_argument("--rate", type=int, default=2000)
    b.add_argument("--seconds", type=float, default=20)
    f = sub.add_parser("flink-latency")
    f.add_argument("--rate", type=int, default=500)
    f.add_argument("--seconds", type=float, default=30)
    f.add_argument("--guarantee", choices=["at-least-once", "exactly-once"], default="at-least-once")
    f.add_argument("--checkpoint-ms", type=int, default=1000)
    args = ap.parse_args()
    if args.cmd == "kafka-throughput":
        kafka_throughput(args.n, args.size, args.partitions)
    elif args.cmd == "kafka-latency":
        kafka_latency(args.rate, args.seconds)
    else:
        flink_latency(args.rate, args.seconds, args.guarantee, args.checkpoint_ms)


if __name__ == "__main__":
    main()
