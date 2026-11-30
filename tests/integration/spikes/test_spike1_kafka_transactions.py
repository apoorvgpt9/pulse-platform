"""Spike 1: Kafka (KRaft, from the Apache tarball) with transactions.

Checks the two behaviours PULSE's exactly-once design rests on:
1. read_committed consumers never see records from an aborted transaction;
2. consume-transform-produce with send_offsets_to_transaction commits output and input offsets atomically.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable

import pytest
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from .conftest import record

pytestmark = [pytest.mark.integration, pytest.mark.spike]


def _drain(bootstrap: str, topic: str, isolation: str, expect_at_least: int, timeout_s: float = 20) -> list[bytes]:
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"spike1-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": isolation,
        }
    )
    c.subscribe([topic])
    out: list[bytes] = []
    idle = 0
    while idle < 6 and len(out) < 10_000:
        msgs = c.consume(500, timeout=timeout_s / 10)
        if not msgs:
            idle += 1
            if len(out) >= expect_at_least:
                idle += 2
            continue
        idle = 0
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
            out.append(m.value())
    c.close()
    return out


def test_transactions_hide_aborted_records(bootstrap: str, fresh_topic: Callable[[str, int], str]) -> None:
    topic = fresh_topic("spike1.tx", 3)
    p = Producer({"bootstrap.servers": bootstrap, "transactional.id": f"spike1-{uuid.uuid4()}", "linger.ms": 5})
    p.init_transactions(10)
    p.begin_transaction()
    for i in range(100):
        p.produce(topic, key=str(i % 7).encode(), value=f"committed-{i}".encode())
    p.commit_transaction(30)
    p.begin_transaction()
    for i in range(50):
        p.produce(topic, key=str(i % 7).encode(), value=f"aborted-{i}".encode())
    p.flush(10)
    p.abort_transaction(30)

    committed = _drain(bootstrap, topic, "read_committed", 100)
    uncommitted = _drain(bootstrap, topic, "read_uncommitted", 150)
    assert len(committed) == 100
    assert all(v.startswith(b"committed-") for v in committed)
    assert len(uncommitted) == 150

    # consume-transform-produce: offsets of the input are committed inside the output transaction
    out_topic = fresh_topic("spike1.out", 3)
    group = f"spike1-ctp-{uuid.uuid4()}"
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )
    c.subscribe([topic])
    tp = Producer({"bootstrap.servers": bootstrap, "transactional.id": f"spike1-ctp-{uuid.uuid4()}"})
    tp.init_transactions(10)
    seen = 0
    idle = 0
    while seen < 100 and idle < 10:
        msgs = c.consume(50, timeout=2)
        if not msgs:
            idle += 1
            continue
        tp.begin_transaction()
        for m in msgs:
            tp.produce(out_topic, key=m.key(), value=m.value().upper())
        seen += len(msgs)
        tp.send_offsets_to_transaction(c.position(c.assignment()), c.consumer_group_metadata(), 10)
        tp.commit_transaction(30)
    committed_offsets = c.committed([TopicPartition(topic, p_) for p_ in range(3)], timeout=10)
    c.close()
    transformed = _drain(bootstrap, out_topic, "read_committed", 100)
    total_committed_offset = sum(max(t.offset, 0) for t in committed_offsets)

    assert seen == 100
    assert len(transformed) == 100
    # 100 data records + 2 transaction markers (commit + abort) per partition that had records
    assert total_committed_offset >= 100

    record(
        "spike1-kafka-transactions",
        {
            "kafka_bootstrap": bootstrap,
            "read_committed_count": len(committed),
            "read_uncommitted_count": len(uncommitted),
            "ctp_input_seen": seen,
            "ctp_output_read_committed": len(transformed),
            "ctp_committed_offsets_sum": total_committed_offset,
            "result": "PASS",
        },
    )
