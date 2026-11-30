# 0003: Lakekeeper as the Iceberg REST catalog, on RustFS (S3 API), at every tier

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 0 spike 2

## Context

AS OF used a JDBC catalog, which left lineage gaps and no clean multi-engine story. PULSE needs one catalog that Flink (writer), pyiceberg/DuckDB (offline store, B4) and later Trino-class engines can share. PLAN.md asked to spike Lakekeeper and Apache Polaris.

Spike 2 ran the same Flink job jar against both, writing 1000 Kafka records and reading them back with pyiceberg. Both passed ([spikes.md](../spikes.md#spike-2-in-detail-two-rest-catalogs)).

## Decision

Use **Lakekeeper 0.15.1** (Postgres-backed) with **RustFS** as S3 storage, at Tier A as well as Tier B. Clients use Lakekeeper's **S3 remote signing**, so no client holds S3 keys.

## Alternatives considered

| Option | Why not (or why not yet) |
|---|---|
| Apache Polaris 1.9.1 | Passed too, and has the stronger governance story (ASF) and built-in RBAC. Rejected *for this machine* on memory (319 MiB vs 85 MiB idle), on setup weight (5 calls vs 2), and because S3-without-STS requires clients to hold static S3 keys. Its configuration stays in `infra/local/polaris/` |
| JDBC catalog | Tier-A-only, no REST, the AS OF gaps |
| Hive Metastore | Heavy, and the ecosystem is moving to REST |
| Local filesystem warehouse at Tier A | Would be a second code path (rule: one code path, PLAN.md §3) |

## Consequences

- pyiceberg needs `s3fs`, because it implements remote signing only through fsspec.
- Lakekeeper needs Postgres before it starts (`lakekeeper migrate`), and its metrics port must move off :9000.
- Flink needs the Hadoop client in `lib/` and Iceberg's AWS bundle in the job jar.

## What would change this

A larger machine (Polaris's memory then matters less), a requirement for fine-grained catalog RBAC, or Lakekeeper falling behind the Iceberg REST spec.
