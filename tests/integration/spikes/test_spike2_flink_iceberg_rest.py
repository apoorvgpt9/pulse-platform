"""Spike 2: Flink (local session cluster) reads Kafka and writes an Iceberg table through a REST catalog;
pyiceberg reads it back. Run against both candidates: Lakekeeper and Apache Polaris, on RustFS (S3 API).

The Flink job is the same jar for both; only catalog properties differ. Results per catalog are recorded,
including the setup steps each one needed (an input to the REST-catalog ADR).
"""

from __future__ import annotations

import os
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .conftest import ROOT, record

pytestmark = [pytest.mark.integration, pytest.mark.spike, pytest.mark.slow]

S3 = {"endpoint": "http://127.0.0.1:9000", "access": "pulse-local-access", "secret": "pulse-local-secret"}
REGION = "ap-south-1"
JAR = ROOT / "flink" / "spikes" / "build" / "libs" / "spikes-0.1.0.jar"
FLINK = ROOT / ".tools" / "flink" / "bin" / "flink"
N = 1000


def _bucket(name: str) -> None:
    from pyarrow import fs

    s3 = fs.S3FileSystem(
        access_key=S3["access"], secret_key=S3["secret"], endpoint_override="127.0.0.1:9000",
        scheme="http", region=REGION, allow_bucket_creation=True,
    )  # fmt: skip
    try:
        s3.create_dir(name)
    except OSError as exc:  # already exists
        if "BucketAlreadyOwnedByYou" not in str(exc) and "already" not in str(exc).lower():
            raise


def _lakekeeper() -> tuple[dict[str, str], dict[str, str], list[str]]:
    base = "http://localhost:8281"
    steps = []
    r = httpx.post(f"{base}/management/v1/bootstrap", json={"accept-terms-of-use": True}, timeout=30)
    steps.append(f"POST /management/v1/bootstrap -> {r.status_code}")
    _bucket("lakekeeper")
    wh = {
        "warehouse-name": "spike",
        "storage-profile": {
            "type": "s3", "bucket": "lakekeeper", "key-prefix": "warehouse", "endpoint": S3["endpoint"],
            "region": REGION, "path-style-access": True, "flavor": "s3-compat", "sts-enabled": False,
        },
        "storage-credential": {
            "type": "s3", "credential-type": "access-key",
            "aws-access-key-id": S3["access"], "aws-secret-access-key": S3["secret"],
        },
    }  # fmt: skip
    r = httpx.post(f"{base}/management/v1/warehouse", json=wh, timeout=30)
    steps.append(f"POST /management/v1/warehouse -> {r.status_code}")
    already = r.status_code == 400 and "Overlap" in r.text  # created by an earlier run: fine
    assert r.status_code in (200, 201, 409) or already, r.text
    flink = {"uri": f"{base}/catalog", "warehouse": "spike", "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"}
    py = {"uri": f"{base}/catalog", "warehouse": "spike"}
    return flink, py, steps


def _polaris() -> tuple[dict[str, str], dict[str, str], list[str]]:
    base = "http://localhost:8181"
    steps = []
    tok = httpx.post(
        f"{base}/api/catalog/v1/oauth/tokens",
        data={"grant_type": "client_credentials", "client_id": "root", "client_secret": "pulse-local-secret",
              "scope": "PRINCIPAL_ROLE:ALL"},
        timeout=30,
    )  # fmt: skip
    steps.append(f"POST /api/catalog/v1/oauth/tokens -> {tok.status_code}")
    tok.raise_for_status()
    h = {"Authorization": f"Bearer {tok.json()['access_token']}"}
    _bucket("polaris")
    cat = {
        "catalog": {
            "name": "spike", "type": "INTERNAL",
            "properties": {"default-base-location": "s3://polaris/warehouse"},
            "storageConfigInfo": {
                "storageType": "S3", "allowedLocations": ["s3://polaris/warehouse"],
                "endpoint": S3["endpoint"], "pathStyleAccess": True, "stsUnavailable": True, "region": REGION,
            },
        }
    }  # fmt: skip
    r = httpx.post(f"{base}/api/management/v1/catalogs", json=cat, headers=h, timeout=30)
    steps.append(f"POST /api/management/v1/catalogs -> {r.status_code}")
    assert r.status_code in (200, 201, 409), r.text
    r = httpx.post(
        f"{base}/api/management/v1/catalogs/spike/catalog-roles",
        json={"catalogRole": {"name": "spike_admin"}}, headers=h, timeout=30,
    )  # fmt: skip
    steps.append(f"POST catalog-roles -> {r.status_code}")
    r = httpx.put(
        f"{base}/api/management/v1/catalogs/spike/catalog-roles/spike_admin/grants",
        json={"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}, headers=h, timeout=30,
    )  # fmt: skip
    steps.append(f"PUT grants CATALOG_MANAGE_CONTENT -> {r.status_code}")
    r = httpx.put(
        f"{base}/api/management/v1/principal-roles/service_admin/catalog-roles/spike",
        json={"catalogRole": {"name": "spike_admin"}}, headers=h, timeout=30,
    )  # fmt: skip
    steps.append(f"PUT principal-role -> catalog-role -> {r.status_code}")
    common = {
        "uri": f"{base}/api/catalog", "warehouse": "spike", "credential": "root:pulse-local-secret",
        "scope": "PRINCIPAL_ROLE:ALL", "s3.endpoint": S3["endpoint"], "s3.path-style-access": "true",
        "s3.access-key-id": S3["access"], "s3.secret-access-key": S3["secret"], "client.region": REGION,
    }  # fmt: skip
    flink = {**common, "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"}
    py = {**common, "s3.region": REGION}
    return flink, py, steps


CATALOGS = {"lakekeeper": _lakekeeper, "polaris": _polaris}


def _reachable(url: str) -> bool:
    try:
        return httpx.get(url, timeout=3).status_code < 500
    except httpx.HTTPError:
        return False


@pytest.mark.parametrize("catalog", sorted(CATALOGS))
def test_flink_kafka_to_iceberg_rest_then_pyiceberg(catalog: str, bootstrap: str) -> None:
    probe = {"lakekeeper": "http://localhost:8281/health", "polaris": "http://localhost:8182/q/health/ready"}
    if not _reachable(probe[catalog]):
        pytest.skip(f"{catalog} not running")
    if not JAR.exists():
        pytest.skip("build the spikes jar first: (cd flink && ./gradlew :spikes:shadowJar)")
    flink_props, py_props, steps = CATALOGS[catalog]()

    topic = f"spike2.{catalog}.{uuid.uuid4().hex[:6]}"
    admin = AdminClient({"bootstrap.servers": bootstrap})  # keep a reference until the future resolves
    admin.create_topics([NewTopic(topic, 2, 1)])[topic].result()
    p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
    for i in range(N):
        p.produce(topic, key=str(i).encode(), value=f"{i},payload-{i}".encode())
    p.flush(30)

    table = f"events_{uuid.uuid4().hex[:6]}"
    args = [str(FLINK), "run", "-m", "localhost:8090", "-c", "io.pulse.flink.spikes.IcebergRestSpikeJob",
            str(JAR), "--bootstrap", bootstrap, "--topic", topic, "--namespace", "spike", "--table", table]  # fmt: skip
    for k, v in flink_props.items():
        args += [f"--cat.{k}", v]
    env = {**os.environ, "AWS_REGION": REGION}
    t0 = time.monotonic()
    proc = subprocess.run(args, capture_output=True, text=True, timeout=600, env=env)
    flink_s = time.monotonic() - t0
    log = (proc.stdout + proc.stderr)[-3000:]
    assert proc.returncode == 0, log

    from pyiceberg.catalog import load_catalog

    cat = load_catalog(catalog, **{"type": "rest", **py_props})
    tbl = cat.load_table(f"spike.{table}")
    arrow = tbl.scan().to_arrow()
    ids = sorted(arrow.column("id").to_pylist())
    snapshots = len(tbl.snapshots())
    result: dict[str, Any] = {
        "catalog": catalog,
        "setup_steps": steps,
        "flink_job_seconds": round(flink_s, 1),
        "rows_read_back": arrow.num_rows,
        "distinct_ids": len(set(ids)),
        "snapshots": snapshots,
        "table_location": tbl.location(),
        "result": "PASS" if ids == list(range(N)) else "FAIL",
    }
    record(f"spike2-iceberg-{catalog}", result)
    assert ids == list(range(N))
    assert Path(JAR).exists()
