"""Avro with a Confluent-compatible schema registry (Apicurio ccompat at every tier, ADR 0002).

Wire format: magic byte 0, 4-byte big-endian schema id, Avro binary (schemaless). Writer schemas are fetched
by id and cached; readers resolve the writer schema to their own reader schema (Avro schema resolution), so
a v1 consumer keeps working while producers move to v2 (B5).
"""

from __future__ import annotations

import io
import json
import struct
from functools import lru_cache
from pathlib import Path
from typing import Any

import fastavro
import httpx

SCHEMA_ROOT = Path(__file__).resolve().parents[3] / "schemas" / "avro"
_MAGIC = 0
_HEADER = struct.Struct(">bI")
_CT = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


def _plain(schema: Any) -> Any:
    """The same schema without ``logicalType`` annotations, so timestamps read back as epoch-ms ints.

    PULSE keeps time as integer epoch milliseconds everywhere (exact, comparable, no time zones). The
    registered schema keeps the logical types for other consumers; only our read path strips them.
    """
    if isinstance(schema, dict):
        return {k: _plain(v) for k, v in schema.items() if k != "logicalType"}
    if isinstance(schema, list):
        return [_plain(x) for x in schema]
    return schema


def load_schema(topic: str, version: int | str = "current") -> dict[str, Any]:
    """Load ``schemas/avro/<topic>/v<N>.avsc`` (``current`` = highest version on disk)."""
    d = SCHEMA_ROOT / topic
    if version == "current":
        files = sorted(d.glob("v*.avsc"), key=lambda p: int(p.stem[1:]))
        if not files:
            raise FileNotFoundError(f"no schema for {topic}")
        path = files[-1]
    else:
        path = d / f"v{version}.avsc"
    schema: dict[str, Any] = json.loads(path.read_text())
    return schema


class RegistryClient:
    def __init__(self, url: str, timeout: float = 10.0) -> None:
        self.url = url.rstrip("/")
        self.http = httpx.Client(timeout=timeout)

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        r = self.http.post(f"{self.url}/subjects/{subject}/versions", json={"schema": json.dumps(schema)}, headers=_CT)
        r.raise_for_status()
        return int(r.json()["id"])

    def lookup(self, subject: str, schema: dict[str, Any]) -> int:
        r = self.http.post(f"{self.url}/subjects/{subject}", json={"schema": json.dumps(schema)}, headers=_CT)
        r.raise_for_status()
        return int(r.json()["id"])

    @lru_cache(maxsize=256)  # noqa: B019 - one client per process; ids are immutable
    def schema_by_id(self, schema_id: int) -> str:
        r = self.http.get(f"{self.url}/schemas/ids/{schema_id}")
        r.raise_for_status()
        return str(r.json()["schema"])

    def set_compatibility(self, subject: str | None, level: str) -> None:
        path = f"/config/{subject}" if subject else "/config"
        r = self.http.put(self.url + path, json={"compatibility": level}, headers=_CT)
        r.raise_for_status()

    def check_compatibility_all_versions(self, subject: str, schema: dict[str, Any]) -> tuple[bool, list[str]]:
        """Checks against every registered version, honouring the transitive setting (spike 4)."""
        r = self.http.post(
            f"{self.url}/compatibility/subjects/{subject}/versions?verbose=true",
            json={"schema": json.dumps(schema)},
            headers=_CT,
        )
        if r.status_code == 404:  # no versions yet: anything is compatible
            return True, []
        r.raise_for_status()
        body = r.json()
        return bool(body.get("is_compatible")), list(body.get("messages") or [])


class AvroSerde:
    """Serialise dicts for one topic with its writer schema; deserialise any registered writer version."""

    def __init__(
        self, registry: RegistryClient | None, topic: str, schema: dict[str, Any], *, auto_register: bool = True
    ) -> None:
        self.topic = topic
        self.subject = f"{topic}-value"  # TopicNameStrategy
        self.schema = schema
        self.parsed = fastavro.parse_schema(schema)
        self.reader = fastavro.parse_schema(_plain(schema))
        self.registry = registry
        self.schema_id: int = 0  # 0 = no registry (tests and file mode)
        if registry is not None:
            self.schema_id = (
                registry.register(self.subject, schema) if auto_register else registry.lookup(self.subject, schema)
            )
        self._writers: dict[int, Any] = {}

    def serialize(self, value: dict[str, Any], _topic: str | None = None) -> bytes:
        buf = io.BytesIO()
        buf.write(_HEADER.pack(_MAGIC, self.schema_id))
        fastavro.schemaless_writer(buf, self.parsed, value)
        return buf.getvalue()

    __call__ = serialize

    def _writer_schema(self, schema_id: int) -> Any:
        if schema_id not in self._writers:
            if self.registry is None:
                raise RuntimeError("no registry configured to resolve writer schema id")
            self._writers[schema_id] = fastavro.parse_schema(_plain(json.loads(self.registry.schema_by_id(schema_id))))
        return self._writers[schema_id]

    def deserialize(self, data: bytes) -> dict[str, Any]:
        magic, schema_id = _HEADER.unpack_from(data)
        if magic != _MAGIC:
            raise ValueError(f"not Confluent wire format (magic {magic})")
        writer = self.reader if schema_id == self.schema_id else self._writer_schema(schema_id)
        out = fastavro.schemaless_reader(io.BytesIO(data[_HEADER.size :]), writer, self.reader)
        if not isinstance(out, dict):
            raise TypeError("PULSE topics carry Avro records")
        return out
