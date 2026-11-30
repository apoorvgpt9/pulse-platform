# 0010: Avro as the contract format for every PULSE-produced topic

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 2

## Context

B5 demands schema evolution with no downtime: a producer moves to v2 under load with no consumer restart and no dead-letter growth, and a breaking v3 is refused twice (registry and CI). Consumers are written in Python (decision service, analytics) and Java (Flink).

## Decision

- **Avro**, one schema file per version in `schemas/avro/<topic>/vN.avsc`, the source of truth. The Flink jobs read and write `GenericRecord`s against the schema files bundled in each job jar (`AvroCodec.bundled`); the build can also generate SpecificRecord classes with avro-compiler from an optional reader list (`schemas/avro/reader-schemas.txt`, one version per record), which no job needs so far. Python uses the files directly.
- **Confluent wire format** (magic byte, 4-byte schema id) against Apicurio's Confluent-compatible API (ADR 0002), subject naming `<topic>-value`.
- The registry's global rule is **BACKWARD_TRANSITIVE**; the CI gate (`tools/schemas_check.py`, `make schemas-check`) additionally requires **FULL_TRANSITIVE** across the whole history, because producers upgrade first (ADR 0001 C11). The gate uses the all-versions endpoint.
- Time is `timestamp-millis` in schemas, read as integer epoch milliseconds in Python (logical types stripped on the read path).
- Money is integer **paise** (`long`), so sums are exact and batch recomputations can match streaming results bit for bit (B3).
- **Exception:** `policy.changes` carries Debezium's JSON change envelope (ADR 0017); its contract is the source table DDL plus a contract test.
- Contract tests (`tests/contract/`) check: every Avro topic has a schema; versions are contiguous; field names are snake_case; **no PII-shaped field unless it is a `*_token`** (ADR 0001 C2); member-keyed topics carry `member_token`; the generator's messages validate against the schemas.

## Alternatives considered

| Option | Why not |
|---|---|
| JSON without schemas | No enforced contract; B5's "v3 rejected" would have nothing to reject |
| JSON Schema | Weaker evolution semantics (no reader/writer resolution) |
| Protobuf | A fine choice; Avro wins here because reader/writer schema resolution is part of the format (exactly what B5 exercises), and Flink/Iceberg tooling for Avro is the most mature |

## Consequences

- Every new field on a live topic must be optional with a default; removing or retyping a field is a new topic (or a coordinated, consumer-first migration documented in a runbook).
- Writers must register before producing (`auto_register` in `pulse.common.avro.AvroSerde`), readers fetch writer schemas by id and cache them.

## What would change this

A move to Protobuf for cross-language RPC reuse, or a registry that enforces FULL_TRANSITIVE natively per subject (then the CI gate's second check becomes redundant).
