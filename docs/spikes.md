# Phase 0 spikes

> **In one sentence:** before building, each risky integration was proven with a small automated test; all seven passed, and the results below are copied from the JSON each test wrote into [`_generated/spikes/`](_generated/spikes/).

Run them again with `make spikes` (Tier A services up; spikes 3, 6 and 7 also need `make cluster-up`).

| # | Spike | Test | Result | Decision it drove |
|---|---|---|---|---|
| 1 | Kafka (KRaft tarball): produce/consume with a transaction | `tests/integration/spikes/test_spike1_kafka_transactions.py` | **PASS**: read_committed saw 100 records, read_uncommitted 150 (50 aborted); consume-transform-produce with `send_offsets_to_transaction` moved 100 → 100 | Transactions are the Kafka-to-Kafka part of the exactly-once design (ADR 0001, 0008) |
| 2 | Flink → Iceberg REST catalog → pyiceberg, both candidates | `test_spike2_flink_iceberg_rest.py` | **PASS ×2**: Lakekeeper and Polaris each read back 1000/1000 rows, 1 snapshot, ~10 s job | **Lakekeeper** chosen (ADR 0003) |
| 3 | Flink Kubernetes Operator deploys a job on kind | `test_spike3_flink_operator_kind.py` | **PASS**: Flink 2.3 job RUNNING/STABLE after 102 s (includes first image pull) | Operator 1.16.1 confirmed for Tier B |
| 4 | Registry compatibility rules enforced (Apicurio vs Karapace) | `test_spike4_registry.py` | **PASS ×2**: both return 409 for the breaking version under BACKWARD_TRANSITIVE | **Apicurio** chosen (ADR 0002) |
| 5 | Feast with Valkey: push then read | `test_spike5_feast_valkey.py` | **PASS**: values read back exactly; `get_online_features` p50 0.32 ms, p99 0.56 ms | Feast stays in (cut-order item 4 not needed) |
| 6 | Chaos Mesh pod-kill on kind | `test_spike6_chaos_mesh.py` | **PASS**: TaskManager replaced in 1.7 s, job RESTARTING → RUNNING, Flink `numRestarts` 0 → 1 | Chaos Mesh 2.8.9 confirmed |
| 7 | Argo CD sync from in-cluster Gitea | `test_spike7_argocd_gitea.py` | **PASS**: Synced + Healthy in 3.7 s at revision `7eade7e` | GitOps without GitHub credentials confirmed |

## Spike 2 in detail: two REST catalogs

```mermaid
sequenceDiagram
  participant K as Kafka topic
  participant F as Flink job (same jar)
  participant C as REST catalog
  participant S as RustFS (S3)
  participant P as pyiceberg
  K->>F: bounded read, 1000 records
  F->>S: write Parquet data files
  F->>C: commit snapshot (at the final checkpoint)
  C->>S: write table metadata
  P->>C: load table
  P->>S: read data files
```

| | Lakekeeper 0.15.1 | Apache Polaris 1.9.1 |
|---|---|---|
| Runtime | Rust binary | Java (Quarkus) |
| Idle memory (RSS, measured) | **85 MiB** | 319 MiB (in-memory persistence) |
| Persistence | Postgres (required) | in-memory, or relational JDBC |
| Setup calls | 2 (bootstrap, create warehouse) | 5 (token, catalog, catalog role, grant, assign) |
| S3 without STS | **remote signing**: clients never hold S3 keys | clients need static S3 keys (`SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION`), and the server needed `AWS_ENDPOINT_URL_S3` or it went to real AWS |
| Client gotcha | pyiceberg needs `s3fs` for remote signing | — |
| Governance | single-vendor open source (Apache-2.0) | Apache Software Foundation project |

Raw results: [`spike2-iceberg-lakekeeper.json`](_generated/spikes/spike2-iceberg-lakekeeper.json), [`spike2-iceberg-polaris.json`](_generated/spikes/spike2-iceberg-polaris.json). The Lakekeeper JSON shows `400` for its setup steps because the warehouse already existed from an earlier attempt in the same run; the setup is idempotent.

## Spike 4 in detail: two schema registries

Both refuse a breaking version. They differ in *how you ask*:

| Check | Apicurio 3.3.6 (ccompat) | Karapace 6.2.4 |
|---|---|---|
| `POST /compatibility/subjects/{s}/versions/latest` with a schema compatible with v2 but not v1, under BACKWARD_TRANSITIVE | compatible (checks **only the latest**, which is what Confluent's API reference says that endpoint does) | incompatible (applies transitivity here) |
| `POST /compatibility/subjects/{s}/versions` (all versions) | incompatible (correct) | **404: endpoint not implemented** |
| Register that schema | **409** | **409** |
| Native distribution reachable from this machine | yes (Quarkus tarball, GitHub release asset) | no (not on PyPI; source archive blocked; image only) |

So `make schemas-check` uses the all-versions endpoint, and Tier A can run the registry without Docker. Raw results: [`spike4-registry-apicurio.json`](_generated/spikes/spike4-registry-apicurio.json), [`spike4-registry-karapace.json`](_generated/spikes/spike4-registry-karapace.json).

## Fallbacks recorded (rule 14 and rule 4)

| Problem | Fallback taken |
|---|---|
| Karapace has no native distribution reachable here | Apicurio at both tiers |
| Chaos Mesh chart pulls from `cr.chaos-mesh.dev` (not mirrored) | `images.registry=ghcr.io` (the chart notes that `cr.chaos-mesh.dev` proxies ghcr.io) |
| Argo CD chart's Redis image is on ECR Public, which returns "Data limit exceeded" here | `valkey/valkey:9.2.1` |
| kind on cgroup v1 without `CAP_SYS_RESOURCE` | `failCgroupV1: false` + containerd `restrict_oom_score_adj = true` |
| Valkey binaries are on a blocked host | Ubuntu `valkey-server` 7.2.14 at Tier A |

## Micro-benchmarks (rule 18)

Measured with [`tests/load/micro_bench.py`](../tests/load/micro_bench.py); JSON in [`_generated/bench/`](_generated/bench/). The first latency run reported a p50 of ~105 ms. That turned out to be a measurement artefact: `consume(1000, timeout=0.2)` waits for 1000 messages *or* 200 ms. The fixed harness reads small batches with a 5 ms timeout and drops a 2-second warm-up.

| Benchmark | Result |
|---|---|
| Python producer, 400 B, acks=all, idempotent, lz4 | 301,722 msg/s (120.7 MB/s) |
| Python consumer | 993,911 msg/s |
| Kafka produce → consume latency at 2,000 msg/s | p50 4.5 ms, p99 12.6 ms |
| Kafka → Flink → Kafka, **at-least-once** sink, 500 msg/s | p50 5.6 ms, p99 17.5 ms |
| Kafka → Flink → Kafka, **exactly-once** sink, 1 s checkpoints | p50 539 ms, p99 1,044 ms |
| Feast/Valkey online read | p50 0.32 ms, p99 0.56 ms |

The last two Flink rows are the most important numbers of Phase 0: a transactional Flink sink makes records visible only when a checkpoint completes, so each exactly-once Flink hop adds about half a checkpoint interval on average and a full interval at the tail. The B1 budget and ADR 0001 are built on that fact.
