"""Consumer lag per group and topic, in records and in seconds (Phase 10): `pulse observe lag --port 9466`.

Lag in records is end offset minus committed offset. Lag in *seconds* is what alerts need: now minus the broker
timestamp (LogAppendTime) of the oldest record the group has not committed, fetched with one read per lagging
partition. Flink's Kafka sources commit their offsets on checkpoint, so Flink jobs appear here too.
"""

from __future__ import annotations

import re
import time
from typing import Any

import structlog
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from prometheus_client import Gauge, start_http_server

from pulse.common.config import profile

log = structlog.get_logger("pulse.lag")
LAG_RECORDS = Gauge("pulse_consumer_lag_records", "End offset minus committed offset", ["group", "topic"])
LAG_SECONDS = Gauge("pulse_consumer_lag_seconds", "Age of the oldest uncommitted record", ["group", "topic"])
DEFAULT_GROUPS = r"^(decision-|flink-|clickhouse-)"


def measure(admin: AdminClient, probe: Consumer, pattern: str = DEFAULT_GROUPS) -> list[dict[str, Any]]:
    groups = [g.group_id for g in admin.list_consumer_groups(request_timeout=10).result().valid
              if re.search(pattern, g.group_id)]  # fmt: skip
    out: list[dict[str, Any]] = []
    now_ms = int(time.time() * 1000)
    for group in sorted(groups):
        from confluent_kafka import ConsumerGroupTopicPartitions  # noqa: PLC0415

        res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)], request_timeout=10)
        committed = res[group].result().topic_partitions or []
        per_topic: dict[str, tuple[int, int]] = {}
        for tp in committed:
            if tp.offset < 0:
                continue
            _lo, hi = probe.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=10)
            lag = max(hi - tp.offset, 0)
            age = 0
            if lag > 0:
                probe.assign([TopicPartition(tp.topic, tp.partition, tp.offset)])
                m = probe.poll(5.0)
                if m is not None and m.error() is None:
                    age = max(now_ms - int(m.timestamp()[1]), 0)
            records, seconds = per_topic.get(tp.topic, (0, 0))
            per_topic[tp.topic] = (records + lag, max(seconds, age))
        for topic, (records, age_ms) in per_topic.items():
            out.append({"group": group, "topic": topic, "records": records, "seconds": age_ms / 1000.0})
    return out


def serve(port: int, interval_s: float = 15.0, pattern: str = DEFAULT_GROUPS) -> None:
    cfg = profile()
    admin = AdminClient({"bootstrap.servers": cfg["kafka"]["bootstrap"]})
    probe = Consumer({"bootstrap.servers": cfg["kafka"]["bootstrap"], "group.id": "pulse-lag-probe",
                      "enable.auto.commit": False, "isolation.level": "read_committed"})  # fmt: skip
    start_http_server(port, addr="127.0.0.1")
    while True:
        try:
            for row in measure(admin, probe, pattern):
                LAG_RECORDS.labels(row["group"], row["topic"]).set(row["records"])
                LAG_SECONDS.labels(row["group"], row["topic"]).set(row["seconds"])
        except Exception as e:  # keep serving the last values; the next round retries
            log.warning("lag measurement failed", error=str(e))
        time.sleep(interval_s)
