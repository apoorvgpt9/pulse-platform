# 0015: Iceberg on S3 as the offline store and the history

- **Status:** accepted (implemented in Phase 7; B4 verifies it)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 7 (details of ADR 0001 C1)

## Context

Kafka keeps 7 days of the decision-path topics (3 days of `stay.events` at Tier B), but B4 replays 30 days through the feature code, B7 explains last week's decisions down to their input offsets, and training needs months. A second store must hold history: complete, exactly once, cheap, readable by Flink, Python and analytics engines, and carrying enough information to reconstruct point-in-time state (ADR 0029 needs each input's ingest time, partition and offset).

## Decision

- **Apache Iceberg** tables in the Lakekeeper REST catalog (ADR 0003) on S3 (RustFS at Tier A).
- **`raw.events`**, one table for every topic: `(topic, kafka_partition, kafka_offset, ingest_time, ingest_day, record_key, record_value)`, partitioned by topic and ingest day (UTC). Values are kept as produced (Confluent-framed Avro, Debezium JSON for `policy.changes`). Reading a row back gives exactly the record a consumer saw, with its recorded coordinates.
- **Exactly once** by the Flink Iceberg sink (`IcebergSinkJob`): data files are committed when a checkpoint completes, together with the Kafka source offsets, so a failure re-reads exactly the uncommitted events.
- **`features.request_vectors`**: backfilled feature vectors, one feature-set version per run (`feature_set`, `backfill_run`).
- **Kappa-style backfill** (`FeatureBackfillJob`): the same Flink feature pipeline as the live job (`RequestFeaturesJob.features`), with an Iceberg source instead of Kafka and the *recorded* ingest times. It reads bounded history without watermarks, so every request waits for the end of input, when all its inputs are present. Duplicated requests resolve to the lowest partition and offset, as live. It writes only its own table, so live traffic is untouched.
- **Maintenance** (`IcebergMaintenance`): streaming commits leave many small files, so a job compacts them to 128 MB and expires snapshots older than 24 h (keeping the last 5). Time travel is available within that retention.
- The Python side reads with pyiceberg (`src/pulse/offline/lake.py`) and decodes with the same registry serde as Kafka consumers.

## Alternatives considered

| Option | Why not |
|---|---|
| Longer Kafka retention (tiered storage) | 30 days of `stay.events` at dev volume is about 48 GB per replica; tiered storage helps size, but Kafka is not a query engine for training or B7 |
| Typed columns per topic in the raw table | Better for ad-hoc SQL (ClickHouse covers analytics, ADR 0016); the bytes-as-produced table makes reconstruction exact and survives schema evolution unchanged |
| Delta Lake or Hudi | Comparable; Iceberg has the REST catalog spec (Lakekeeper, Polaris) and the widest engine support (ADR 0003) |
| A separate history table per consumer | Duplicates the system of record |

## Consequences

- `tests/acceptance/test_b4_online_offline.py` checks that every committed Kafka record of five topics is in the lake exactly once (the same coordinates, no duplicates). It also checks that the backfill reproduces every logged vector, and that the offline reference over the lake equals them.
- History is as complete as the sink is up. A sink outage longer than Kafka retention loses history; the sink's consumer lag needs an alert (Phase 10).
- Readers of `record_value` need the schema registry. Schemas are kept forever (BACKWARD_TRANSITIVE, ADR 0010).

## What would change this

Engines that need typed raw columns at scale (then a typed bronze table is derived from `raw.events`, not replacing it).
