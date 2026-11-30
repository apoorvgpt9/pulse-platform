"""Kafka client conventions shared by every PULSE Python service (ADR 0007).

- Producers are idempotent with ``acks=all``; transactional producers add a ``transactional.id``.
- Consumers on the decision path read ``read_committed`` and never auto-commit (offsets move inside
  Kafka transactions or after an idempotent side effect).
- A message that cannot be processed goes to ``<topic>.dlq`` with a reason code and its source coordinates
  in headers, so one poison message never blocks a partition.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from pulse.common.config import profile


class DlqReason(StrEnum):
    DESERIALIZATION_FAILED = "DESERIALIZATION_FAILED"  # bytes are not a known Avro schema
    UNKNOWN_SCHEMA_ID = "UNKNOWN_SCHEMA_ID"  # the registry has no such id
    VALIDATION_FAILED = "VALIDATION_FAILED"  # well-formed but semantically invalid (e.g. negative amount)
    PROCESSING_FAILED = "PROCESSING_FAILED"  # still failing after the retry budget


def _security(cfg: dict[str, Any]) -> dict[str, str]:
    k = cfg["kafka"]
    out = {"security.protocol": str(k.get("security_protocol", "PLAINTEXT"))}
    if out["security.protocol"] == "SSL":  # Tier B: mTLS with the service's KafkaUser certificate
        out.update(
            {
                "ssl.ca.location": k["ssl_ca"],
                "ssl.certificate.location": k["ssl_cert"],
                "ssl.key.location": k["ssl_key"],
            }
        )
        if k.get("ssl_endpoint_identification") == "none":  # host-side test harness only (ADR 0020)
            out["ssl.endpoint.identification.algorithm"] = "none"
    return out


def client_base(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Bootstrap servers plus the tier's security settings, for tools that build their own clients."""
    cfg = cfg or profile()
    return {"bootstrap.servers": cfg["kafka"]["bootstrap"], **_security(cfg)}


def producer_config(client_id: str, transactional_id: str | None = None, **extra: Any) -> dict[str, Any]:
    cfg = profile()
    conf: dict[str, Any] = {
        "bootstrap.servers": cfg["kafka"]["bootstrap"],
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 2,
        "compression.type": "lz4",
        **_security(cfg),
    }
    if transactional_id:
        conf["transactional.id"] = transactional_id
        conf["transaction.timeout.ms"] = 30_000
    conf.update(extra)
    return conf


def consumer_config(group_id: str, client_id: str, **extra: Any) -> dict[str, Any]:
    cfg = profile()
    conf: dict[str, Any] = {
        "bootstrap.servers": cfg["kafka"]["bootstrap"],
        "group.id": group_id,
        "client.id": client_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "partition.assignment.strategy": "cooperative-sticky",
        "fetch.wait.max.ms": 10,
        **_security(cfg),
    }
    conf.update(extra)
    return conf


def dlq_headers(reason: DlqReason, error: str, topic: str, partition: int, offset: int) -> list[tuple[str, bytes]]:
    return [
        ("pulse-dlq-reason", reason.value.encode()),
        ("pulse-dlq-error", error[:500].encode()),
        ("pulse-source-topic", topic.encode()),
        ("pulse-source-partition", str(partition).encode()),
        ("pulse-source-offset", str(offset).encode()),
    ]


def send_to_dlq(producer: Any, msg: Any, reason: DlqReason, error: str) -> None:
    """Forward the original bytes, untouched, to ``<topic>.dlq`` (inside the caller's transaction if any)."""
    producer.produce(
        f"{msg.topic()}.dlq",
        key=msg.key(),
        value=msg.value(),
        headers=dlq_headers(reason, error, msg.topic(), msg.partition(), msg.offset()),
    )
