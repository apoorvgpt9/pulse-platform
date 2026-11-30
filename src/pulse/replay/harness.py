"""Operations integration tests and demos need against Tier A: reset, submit, wait, read.

Everything here talks to real services (Kafka, the Flink REST API, Kafka Connect, Postgres); nothing is
mocked, so a passing integration test means the pipeline really works at Tier A.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import httpx
import psycopg
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from pulse.common import topics as topic_cfg
from pulse.common.config import profile

ROOT = Path(__file__).resolve().parents[3]
FLINK_JARS = ROOT / "flink" / "jobs"


def _admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": profile()["kafka"]["bootstrap"]})


def reset_topics(names: Iterable[str], replication: int = 1) -> None:
    """Delete and recreate topics with their configured settings (empty them)."""
    admin = _admin()
    names = list(names)
    existing = set(admin.list_topics(timeout=10).topics)
    to_delete = [n for n in names if n in existing]
    if to_delete:
        for f in admin.delete_topics(to_delete).values():
            f.result()
    want = topic_cfg.desired(replication)
    deadline = time.monotonic() + 60
    while True:
        try:
            fs = admin.create_topics(
                [NewTopic(n, want[n]["partitions"], want[n]["replication"], config=want[n]["config"]) for n in names]
            )
            for f in fs.values():
                f.result()
        except Exception:  # topic deletion is asynchronous: retry until the names are free
            if time.monotonic() > deadline:
                raise
            time.sleep(1)
        else:
            return


# ----------------------------------------------------------------------------- Flink (REST API)
class Flink:
    def __init__(self, rest: str | None = None) -> None:
        self.rest = (rest or profile()["flink"]["rest"]).rstrip("/")
        self.http = httpx.Client(timeout=120)

    def upload(self, jar: Path) -> str:
        with jar.open("rb") as fh:
            r = self.http.post(
                f"{self.rest}/jars/upload", files={"jarfile": (jar.name, fh, "application/x-java-archive")}
            )
        r.raise_for_status()
        return str(r.json()["filename"]).rsplit("/", 1)[-1]

    def run(self, jar_id: str, entry: str, args: list[str], savepoint: str | None = None) -> str:
        body: dict[str, Any] = {"entryClass": entry, "programArgsList": args}
        if savepoint:
            body["savepointPath"] = savepoint
        r = self.http.post(f"{self.rest}/jars/{jar_id}/run", json=body)
        if r.status_code >= 300:
            raise RuntimeError(f"flink run failed: {r.status_code} {r.text[:2000]}")
        return str(r.json()["jobid"])

    def submit(self, job: str, entry: str, args: list[str], savepoint: str | None = None) -> str:
        jar = FLINK_JARS / job / "build" / "libs" / f"{job}-0.1.0.jar"
        if not jar.exists():
            raise FileNotFoundError(f"{jar} (cd flink && ./gradlew :jobs:{job}:shadowJar)")
        return self.run(self.upload(jar), entry, args, savepoint)

    def state(self, job_id: str) -> str:
        return str(self.http.get(f"{self.rest}/jobs/{job_id}").json()["state"])

    def wait_running(self, job_id: str, timeout_s: float = 120) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            st = self.state(job_id)
            if st == "RUNNING":
                vertices = self.http.get(f"{self.rest}/jobs/{job_id}").json()["vertices"]
                if all(v["status"] == "RUNNING" for v in vertices):
                    return
            if st in ("FAILED", "CANCELED", "FINISHED"):
                raise RuntimeError(f"job {job_id} is {st}: {self.exceptions(job_id)[:3000]}")
            time.sleep(1)
        raise TimeoutError(f"job {job_id} not running after {timeout_s}s")

    def wait_finished(self, job_id: str, timeout_s: float = 900) -> None:
        """Wait for a bounded job to finish (all sources reached their end)."""
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            st = self.state(job_id)
            if st == "FINISHED":
                return
            if st in ("FAILED", "CANCELED"):
                raise RuntimeError(f"job {job_id} is {st}: {self.exceptions(job_id)[:3000]}")
            time.sleep(2)
        raise TimeoutError(f"job {job_id} not finished after {timeout_s}s")

    def exceptions(self, job_id: str) -> str:
        return str(self.http.get(f"{self.rest}/jobs/{job_id}/exceptions").json().get("root-exception", ""))

    def cancel_all(self) -> None:
        for j in self.http.get(f"{self.rest}/jobs/overview").json()["jobs"]:
            if j["state"] not in ("FINISHED", "CANCELED", "FAILED"):
                self.http.patch(f"{self.rest}/jobs/{j['jid']}?mode=cancel")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            jobs = self.http.get(f"{self.rest}/jobs/overview").json()["jobs"]
            if all(j["state"] in ("FINISHED", "CANCELED", "FAILED") for j in jobs):
                return
            time.sleep(1)

    def savepoint(self, job_id: str, directory: str, cancel: bool = False, drain: bool = False) -> str:
        """Trigger a savepoint; ``cancel`` stops the job with it (stop-with-savepoint). ``drain`` first emits
        the final watermark, firing every event-time window and timer (the end of a bounded run)."""
        path = "stop" if cancel else "savepoints"
        body = (
            {"targetDirectory": directory, "drain": drain}
            if cancel
            else {"target-directory": directory, "cancel-job": False}
        )
        r = self.http.post(f"{self.rest}/jobs/{job_id}/{path}", json=body)
        r.raise_for_status()
        trigger = r.json()["request-id"]
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            s = self.http.get(f"{self.rest}/jobs/{job_id}/savepoints/{trigger}").json()
            if s["status"]["id"] == "COMPLETED":
                op = s["operation"]
                if "failure-cause" in op:
                    raise RuntimeError(f"savepoint failed: {op['failure-cause']}")
                return str(op["location"])
            time.sleep(1)
        raise TimeoutError("savepoint did not complete")


# ----------------------------------------------------------------------------- Kafka Connect / Debezium
def debezium_register(
    config_file: Path, name: str | None = None, slot: str | None = None, connect: str = "http://localhost:8083"
) -> str:
    """Register the connector. A fresh name (and slot) forces a new initial snapshot: Kafka Connect keeps
    a connector's source offsets by name, so re-registering the same name resumes instead of snapshotting."""
    cfg = json.loads(config_file.read_text())
    name = name or cfg["name"]
    conf = dict(cfg["config"])
    if slot:
        conf["slot.name"] = slot
    r = httpx.put(f"{connect}/connectors/{name}/config", json=conf, timeout=30)
    r.raise_for_status()
    return name


def debezium_remove_all(prefix: str, slot_prefix: str, connect: str = "http://localhost:8083") -> None:
    """Remove every connector named ``prefix*`` and drop their replication slots."""
    for name in httpx.get(f"{connect}/connectors", timeout=30).json():
        if name.startswith(prefix):
            httpx.delete(f"{connect}/connectors/{name}", timeout=30)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        with psycopg.connect("host=/tmp user=postgres dbname=policy_admin", autocommit=True) as conn:
            rows = conn.execute(
                "SELECT slot_name, active FROM pg_replication_slots WHERE slot_name LIKE %s", (slot_prefix + "%",)
            ).fetchall()
            for slot, active in rows:
                if not active:
                    conn.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
            if all(not a for _s, a in rows) or not rows:
                return
        time.sleep(1)


def reset_consumer_group(group: str, topic: str) -> None:
    """Forget a consumer group's committed offsets (the next run starts from the earliest offset): a replay."""
    del topic  # the whole group is deleted; it must have no active members
    admin = _admin()  # keep a reference: a collected AdminClient never resolves its futures
    for f in admin.delete_consumer_groups([group]).values():
        f.result(timeout=60)


def wait_group_ready(group: str, timeout_s: float = 180) -> None:
    """Wait until a consumer group is Stable with assigned members (e.g. the decision service has loaded its
    model and joined), so traffic sent afterwards does not measure start-up time."""
    from confluent_kafka import ConsumerGroupState  # noqa: PLC0415

    admin = _admin()
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            d = admin.describe_consumer_groups([group], request_timeout=10)[group].result(timeout=15)
            if d.state == ConsumerGroupState.STABLE and any(m.assignment.topic_partitions for m in d.members):
                return
        except Exception:  # noqa: S110 (the group may not exist yet)
            pass
        time.sleep(1)
    raise TimeoutError(f"consumer group {group} not ready after {timeout_s}s")


def group_lag(group: str, topic: str) -> int:
    """Records not yet committed by a consumer group (Flink commits its offsets on checkpoints)."""
    admin = _admin()
    md = admin.list_topics(topic, timeout=10).topics[topic]
    tps = [TopicPartition(topic, p) for p in md.partitions]
    res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, tps)])
    committed = {tp.partition: tp.offset for tp in res[group].result().topic_partitions}
    c = Consumer({"bootstrap.servers": profile()["kafka"]["bootstrap"], "group.id": "pulse-harness-probe"})
    lag = 0
    for p in md.partitions:
        _lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        lag += max(hi - max(committed.get(p, 0), 0), 0)
    c.close()
    return lag


def debezium_remove(name: str, slot: str, connect: str = "http://localhost:8083") -> None:
    """Delete the connector and its replication slot (a stale slot would pin WAL forever)."""
    httpx.delete(f"{connect}/connectors/{name}", timeout=30)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            # Tier A only: the local superuser over the Unix socket (trust auth) may drop slots
            with psycopg.connect("host=/tmp user=postgres dbname=policy_admin", autocommit=True) as conn:
                row = conn.execute("SELECT active FROM pg_replication_slots WHERE slot_name = %s", (slot,)).fetchone()
                if row is None:
                    return
                if not row[0]:
                    conn.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
                    return
        except psycopg.Error:
            pass
        time.sleep(1)


def debezium_status(name: str, connect: str = "http://localhost:8083") -> dict[str, Any]:
    r = httpx.get(f"{connect}/connectors/{name}/status", timeout=30)
    return dict(r.json()) if r.status_code == 200 else {}


# ----------------------------------------------------------------------------- reading results
def end_offsets(topic: str) -> int:
    c = Consumer({"bootstrap.servers": profile()["kafka"]["bootstrap"], "group.id": "pulse-harness-probe"})
    md = c.list_topics(topic, timeout=10).topics[topic]
    total = 0
    for p in md.partitions:
        _lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        total += hi
    c.close()
    return total


def partition_end_offsets(topic: str) -> dict[int, int]:
    """The end offset of every partition (the next offset to be written)."""
    c = Consumer({"bootstrap.servers": profile()["kafka"]["bootstrap"], "group.id": "pulse-harness-probe"})
    md = c.list_topics(topic, timeout=10).topics[topic]
    out = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in md.partitions}
    c.close()
    return out


def wait_quiet(topics: list[str], idle_s: float = 15, timeout_s: float = 900) -> dict[str, int]:
    """Wait until none of the topics has grown for ``idle_s`` seconds (the pipeline has drained)."""
    last = dict.fromkeys(topics, -1)
    stable_since = time.monotonic()
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        now = {t: end_offsets(t) for t in topics}
        if now != last:
            last, stable_since = now, time.monotonic()
        elif time.monotonic() - stable_since >= idle_s:
            return now
        time.sleep(2)
    raise TimeoutError(f"topics still growing after {timeout_s}s: {last}")


def read_all(
    topic: str, decode: Callable[[bytes], dict[str, Any]], isolation: str = "read_committed"
) -> list[dict[str, Any]]:
    """Every record currently in the topic (decoded), with its coordinates and timestamp."""
    c = Consumer(
        {
            "bootstrap.servers": profile()["kafka"]["bootstrap"],
            "group.id": f"pulse-harness-{time.monotonic_ns()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": isolation,
        }
    )
    md = c.list_topics(topic, timeout=10).topics[topic]
    ends = {}
    parts = []
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        if hi > lo:
            ends[p] = hi
            parts.append(TopicPartition(topic, p, lo))
    out: list[dict[str, Any]] = []
    if not parts:
        c.close()
        return out
    c.assign(parts)
    done: set[int] = set()
    idle = 0
    while len(done) < len(ends) and idle < 20:
        msgs = c.consume(2000, timeout=1)
        if not msgs:
            idle += 1
            continue
        idle = 0
        for m in msgs:
            value, part, off = m.value(), m.partition(), m.offset()
            if m.error() or value is None or part is None or off is None:
                continue
            rec = decode(value)
            rec["_partition"], rec["_offset"], rec["_timestamp"] = part, off, m.timestamp()[1]
            out.append(rec)
            if off >= ends[part] - 1:
                done.add(part)
        # transaction markers occupy offsets: a partition is done once its position reaches the end
        for tp in c.position([TopicPartition(topic, p) for p in ends]):
            if tp.offset >= ends[tp.partition]:
                done.add(tp.partition)
    c.close()
    return out
