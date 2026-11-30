"""The Iceberg lake behind the Lakekeeper REST catalog (ADR 0003, 0015): set-up and readers.

``raw.events`` holds every raw event once, as produced, with its topic, partition, offset and recorded
ingest time (ADR 0001 C1). Reading it back gives exactly the records a Kafka consumer saw (decoded with the
same registry serde), with the same coordinates, so the offline point-in-time reference and B4 run on the
history after Kafka retention has passed.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

import httpx

from pulse.common.avro import AvroSerde, RegistryClient, load_schema
from pulse.common.config import profile
from pulse.offline import s3sign

if TYPE_CHECKING:  # readers need pyarrow; `init` must not (the slim services image runs it, Tier B bootstrap)
    import pyarrow as pa

RAW = "raw.events"
VECTORS = "features.request_vectors"


def init(base: str = "http://localhost:8281") -> dict[str, Any]:
    """Create the bucket and the `pulse` warehouse (idempotent)."""
    cfg = profile()
    s3 = cfg["s3"]
    status = s3sign.create_bucket(s3["endpoint"], "lakekeeper", access_key=s3["access_key"],
                                  secret_key=s3["secret_key"], region=s3["region"])  # fmt: skip
    if status not in (200, 409):  # 409: the bucket exists already (ours)
        raise RuntimeError(f"bucket creation failed: HTTP {status}")
    steps: dict[str, Any] = {"bucket": status}
    r = httpx.post(f"{base}/management/v1/bootstrap", json={"accept-terms-of-use": True}, timeout=30)
    steps["bootstrap"] = r.status_code
    wh = {
        "warehouse-name": cfg["catalog"]["warehouse"],
        "storage-profile": {"type": "s3", "bucket": "lakekeeper", "key-prefix": cfg["catalog"]["warehouse"],
                            "endpoint": s3["endpoint"], "region": s3["region"], "path-style-access": True,
                            "flavor": "s3-compat", "sts-enabled": False},
        "storage-credential": {"type": "s3", "credential-type": "access-key", "aws-access-key-id": s3["access_key"],
                               "aws-secret-access-key": s3["secret_key"]},
    }  # fmt: skip
    r = httpx.post(f"{base}/management/v1/warehouse", json=wh, timeout=30)
    steps["warehouse"] = r.status_code
    if r.status_code not in (200, 201, 409) and not (r.status_code == 400 and "Overlap" in r.text):
        raise RuntimeError(f"warehouse creation failed: {r.status_code} {r.text[:500]}")
    return steps


def reset() -> None:
    """Drop the lake tables (tests and demos only: they reset their topics, so offsets restart at 0 and rows of
    an earlier run would share coordinates with the new run's). The jobs recreate them. The catalog owns the
    files (Lakekeeper deletes them); clients hold no S3 credentials of their own, so they do not purge."""
    from pyiceberg.exceptions import NoSuchTableError  # noqa: PLC0415

    cat = catalog()
    for name in (RAW, VECTORS):
        with contextlib.suppress(NoSuchTableError):
            cat.drop_table(name)


def catalog() -> Any:
    from pyiceberg.catalog import load_catalog  # noqa: PLC0415 (heavy import)

    c = profile()["catalog"]
    return load_catalog("pulse", type="rest", uri=c["uri"], warehouse=c["warehouse"])


def table_or_none(name: str) -> Any:
    from pyiceberg.exceptions import NoSuchTableError  # noqa: PLC0415

    try:
        return catalog().load_table(name)
    except NoSuchTableError:
        return None


def _quoted(values: Iterable[str]) -> str:
    return ", ".join("'" + v.replace("'", "''") + "'" for v in sorted(set(values)))


def _scan(name: str, row_filter: str, attempts: int = 6) -> pa.Table:
    """Scan a table; retried with a fresh table load. Right after a table is dropped and recreated (tests and
    demos reset the lake), Lakekeeper's remote signer answered 403 for a short while (seen once at Tier A)."""
    for i in range(attempts):
        try:
            return catalog().load_table(name).scan(row_filter=row_filter).to_arrow()
        except PermissionError:
            if i == attempts - 1:
                raise
            time.sleep(2 * (i + 1))
    raise AssertionError("unreachable")


def raw_rows(topics: Iterable[str]) -> pa.Table:
    return _scan(RAW, f"topic IN ({_quoted(topics)})")


def records(topic: str, rows: pa.Table | None = None) -> list[dict[str, Any]]:
    """One topic's history as decoded records with ``_timestamp`` (ingest), ``_partition``, ``_offset``."""
    t = rows if rows is not None else raw_rows([topic])
    reg = RegistryClient(profile()["registry"]["url"])
    serde = AvroSerde(reg, topic, load_schema(topic))
    out = []
    cols = t.to_pydict()
    for i in range(t.num_rows):
        if cols["topic"][i] != topic:
            continue
        rec = serde.deserialize(cols["record_value"][i])
        ts = cols["ingest_time"][i]
        rec["_timestamp"] = int(ts.timestamp() * 1000) if hasattr(ts, "timestamp") else int(ts)
        rec["_partition"], rec["_offset"] = int(cols["kafka_partition"][i]), int(cols["kafka_offset"][i])
        out.append(rec)
    return out


def coordinates(topics: Iterable[str]) -> dict[str, list[tuple[int, int]]]:
    """(partition, offset) of every stored row per topic (duplicate checks: exactly once)."""
    t = raw_rows(topics).select(["topic", "kafka_partition", "kafka_offset"]).to_pydict()
    out: dict[str, list[tuple[int, int]]] = {}
    for topic, p, o in zip(t["topic"], t["kafka_partition"], t["kafka_offset"], strict=True):
        out.setdefault(topic, []).append((int(p), int(o)))
    return out


def vectors(feature_set: str, run: str | None = None) -> dict[str, dict[str, Any]]:
    """Backfilled vectors of one feature-set version (and optionally one run): request_id -> row."""
    expr = f"feature_set = {_quoted([feature_set])}"
    if run:
        expr += f" AND backfill_run = {_quoted([run])}"
    t = _scan(VECTORS, expr).to_pylist()
    return {r["request_id"]: r for r in t}
