"""Spike 4: schema registry compatibility rules are enforced (Apicurio ccompat vs Karapace).

The same checks run against each candidate:
- BACKWARD_TRANSITIVE is settable per subject;
- a compatible v2 (new optional field with a default) is accepted;
- a v3 that is compatible with v2 but NOT with v1 is rejected (this is what *transitive* adds);
- a type change (int -> string) is rejected;
- confluent-kafka's AvroSerializer/AvroDeserializer round-trip v1 and v2 records through the registry,
  and an old (v1) reader can still read v2 data.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import ConfigCompatibilityLevel, Schema, SchemaRegistryClient, ServerConfig
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from .conftest import record

pytestmark = [pytest.mark.integration, pytest.mark.spike]

REGISTRIES = {
    "apicurio": os.environ.get("PULSE_APICURIO_URL", "http://localhost:8081/apis/ccompat/v7"),
    "karapace": os.environ.get("PULSE_KARAPACE_URL", "http://localhost:8082"),
}

V1 = {
    "type": "record", "name": "SpikeEvent", "namespace": "io.pulse.spike",
    "fields": [{"name": "a", "type": "string"}, {"name": "b", "type": "int"}],
}  # fmt: skip
V2 = {**V1, "fields": [*V1["fields"], {"name": "c", "type": "string", "default": "n/a"}]}
# compatible with V2 (reads V2 data: c present) but not with V1 (V1 data has no c and c has no default)
V3_NOT_TRANSITIVE = {**V1, "fields": [{"name": "a", "type": "string"}, {"name": "c", "type": "string"}]}
V3_TYPE_CHANGE = {**V1, "fields": [{"name": "a", "type": "string"}, {"name": "b", "type": "string"}]}


def _reachable(url: str) -> bool:
    try:
        return httpx.get(f"{url}/subjects", timeout=3).status_code == 200
    except httpx.HTTPError:
        return False


@pytest.mark.parametrize("registry", sorted(REGISTRIES))
def test_registry_enforces_backward_transitive(
    registry: str, bootstrap: str, fresh_topic: Callable[[str, int], str]
) -> None:
    url = REGISTRIES[registry]
    if not _reachable(url):
        pytest.skip(f"{registry} not reachable at {url}")
    topic = fresh_topic(f"spike4.{registry}", 1)
    subject = f"{topic}-value"
    client = SchemaRegistryClient({"url": url})
    results: dict[str, Any] = {"registry": registry, "url": url}

    # Plain BACKWARD first: the non-transitive v3 is accepted against the latest only...
    sub_b = f"{subject}-plain"
    client.set_config(subject_name=sub_b, config=ServerConfig(compatibility=ConfigCompatibilityLevel.BACKWARD))
    client.register_schema(sub_b, Schema(json.dumps(V1), "AVRO"))
    client.register_schema(sub_b, Schema(json.dumps(V2), "AVRO"))
    results["plain_backward_accepts_v3_not_transitive"] = client.test_compatibility(
        sub_b, Schema(json.dumps(V3_NOT_TRANSITIVE), "AVRO")
    )

    # ...BACKWARD_TRANSITIVE rejects it, because it cannot read v1 data.
    client.set_config(
        subject_name=subject,
        config=ServerConfig(compatibility=ConfigCompatibilityLevel.BACKWARD_TRANSITIVE),
    )
    cfg = client.get_config(subject)
    results["subject_compatibility"] = str(cfg.compatibility or cfg.compatibility_level)
    id1 = client.register_schema(subject, Schema(json.dumps(V1), "AVRO"))
    id2 = client.register_schema(subject, Schema(json.dumps(V2), "AVRO"))
    results["v1_id"], results["v2_id"] = id1, id2
    # "/versions/latest" is documented by Confluent as a check against that one version; registries
    # differ here (recorded, not asserted). "/versions" (all versions) honours the transitive setting.
    results["v3_vs_latest_only_compatible"] = client.test_compatibility(
        subject, Schema(json.dumps(V3_NOT_TRANSITIVE), "AVRO")
    )

    def all_versions(schema: dict[str, Any]) -> bool | str:
        try:
            return client.test_compatibility_all_versions(subject, Schema(json.dumps(schema), "AVRO"))
        except SchemaRegistryError as exc:  # Karapace 6.2.4 has no POST /compatibility/subjects/{s}/versions
            return f"endpoint unsupported (HTTP {exc.http_status_code})"

    results["v3_not_transitive_compatible"] = all_versions(V3_NOT_TRANSITIVE)
    results["v3_type_change_compatible"] = all_versions(V3_TYPE_CHANGE)
    results["v3_type_change_vs_latest_compatible"] = client.test_compatibility(
        subject, Schema(json.dumps(V3_TYPE_CHANGE), "AVRO")
    )
    rejected_status = None
    try:
        client.register_schema(subject, Schema(json.dumps(V3_NOT_TRANSITIVE), "AVRO"))
    except SchemaRegistryError as exc:
        rejected_status = exc.http_status_code
    results["v3_register_http_status"] = rejected_status

    # Wire-format round trip with confluent-kafka serializers (Confluent framing: magic 0 + 4-byte id).
    conf = {"auto.register.schemas": False, "use.latest.version": False}
    ser_v1 = AvroSerializer(client, json.dumps(V1), conf=conf)
    ser_v2 = AvroSerializer(client, json.dumps(V2), conf=conf)
    p = Producer({"bootstrap.servers": bootstrap})
    ctx = SerializationContext(topic, MessageField.VALUE)
    p.produce(topic, value=ser_v1({"a": "x", "b": 1}, ctx))
    p.produce(topic, value=ser_v2({"a": "y", "b": 2, "c": "new"}, ctx))
    p.flush(10)
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"spike4-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
        }
    )
    c.subscribe([topic])
    raw: list[bytes] = []
    deadline = time.monotonic() + 20
    while len(raw) < 2 and time.monotonic() < deadline:
        m = c.poll(1)
        if m is not None and not m.error():
            raw.append(m.value())
    c.close()
    as_written = AvroDeserializer(client)  # writer schema from the registry
    old_reader = AvroDeserializer(client, json.dumps(V1))  # a consumer that was never upgraded
    decoded_writer = [as_written(v, ctx) for v in raw]
    decoded_v1 = [old_reader(v, ctx) for v in raw]
    results["decoded_with_writer_schema"] = decoded_writer
    results["decoded_with_v1_reader"] = decoded_v1

    assert results["plain_backward_accepts_v3_not_transitive"] is True
    assert "BACKWARD_TRANSITIVE" in results["subject_compatibility"]
    assert results["v3_not_transitive_compatible"] in (False, "endpoint unsupported (HTTP 404)")
    assert results["v3_type_change_vs_latest_compatible"] is False
    assert rejected_status == 409  # the property B5 needs: the registry refuses the breaking version
    assert decoded_writer == [{"a": "x", "b": 1}, {"a": "y", "b": 2, "c": "new"}]  # v1 bytes carry no c
    assert decoded_v1 == [{"a": "x", "b": 1}, {"a": "y", "b": 2}]
    results["result"] = "PASS"
    record(f"spike4-registry-{registry}", results)
