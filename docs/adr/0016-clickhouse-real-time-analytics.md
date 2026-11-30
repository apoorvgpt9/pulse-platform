# 0016: ClickHouse for real-time analytics, fed by its own Kafka consumers

- **Status:** accepted (implemented in Phase 9)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 9

## Context

Operations need answers in seconds, over every decision so far: turnaround against the SLA, approval, pend and fraud-flag rates, and hospital scorecards. B1 needs a per-hop latency breakdown, and B7 the latency per hop of one decision. Postgres holds decisions for the effectively-once protocol (ADR 0013) and should not serve analytical scans. Iceberg holds history (ADR 0015), but its commits are checkpoint-paced and its readers are batch engines.

## Decision

- **ClickHouse** (26.8 LTS; a native binary at Tier A, the same version as a container at Tier B, `analytics` add-on).
- ClickHouse **consumes Kafka itself**: Kafka engine tables decode the Confluent-framed Avro through the schema registry (`AvroConfluent`, the registry's ccompat API) with `isolation.level=read_committed`. Materialised views then write to `ReplacingMergeTree` tables keyed by each record's identity: `pulse.decisions` by (request_id, decision_version), `pulse.stay_events` by event id, `pulse.hops` by (request, topic, version, partition, offset). The engine is at least once, and the decision service re-emits stored bytes after a crash; a duplicate is the same row and collapses on merge, and exact queries read with `FINAL`.
- **Errors are kept, not dropped**: `kafka_handle_error_mode='stream'`, so an undecodable message goes to `pulse.kafka_errors` with its coordinates.
- **Hops** (`pulse.hops`): the LogAppendTime of each request's record on `preauth.requested`, `preauth.validated`, `preauth.enriched` and `decisions`. One Kafka engine table reads the three preauth topics, with each writer schema from the registry; `revision` is missing in `preauth.requested` and defaults to 0. A cascading view adds the decisions.
- The queries live in `src/pulse/analytics/store.py`: turnaround by request type, daily rates, hospital scorecards. Charts: `src/pulse/analytics/charts.py`.

## Alternatives considered

| Option | Why not |
|---|---|
| Analytics on Postgres (read replica) | Fine at dev volume; scans of 30 days of national volume compete with the decision path's writes, and a replica is one more thing to fail over |
| Druid or Pinot | Built for this, but heavier to run (several process roles); ClickHouse is one binary at Tier A |
| Flink SQL aggregations into Valkey | Pre-computed answers only; no ad-hoc questions, no drill-down |
| Kafka Connect sink into ClickHouse | An extra moving part; the Kafka engine needs none and keeps offsets in ClickHouse's own consumer group |
| Query Iceberg (Trino, DuckDB) | Minutes of freshness (checkpoint-paced commits); right for history and training, not for operations |

## Consequences

- Freshness is about a second: the Kafka engine flushes every 1 s and transactional records appear on commit. The dashboards say "as of" the newest decision time.
- `tests/acceptance/test_b7_explain.py` checks exactness: ClickHouse decision rows equal Postgres decision rows, stay events equal the topic's records, and the error table is empty. The answers and charts are written to `docs/_generated/b7/`.
- Consumer groups are per environment (`clickhouse-` prefix; tests use one per run). ACLs at Tier B grant only read on the three topics (`config/acls.yaml`).
- Schema evolution: `AvroConfluent` reads every registered writer schema. A new field appears in ClickHouse only after the table and view are altered; until then it is ignored, not an error.

## What would change this

National volume beyond one ClickHouse node (shard on hospital id with a Distributed table), or a need for joins with Iceberg history in one query (add a Trino or ClickHouse Iceberg table function over `raw.events`).
