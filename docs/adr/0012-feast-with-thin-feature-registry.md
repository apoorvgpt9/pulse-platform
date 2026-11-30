# 0012: Feast for serving and retrieval; the YAML definitions as the registry

- **Status:** accepted (Feast integration with the offline store lands in Phase 7)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 0 and 4

## Context

PLAN.md §6 asks for Feast (Valkey online, Iceberg or Parquet offline) or a thin in-house registry if Feast fails its spike. Spike 5 passed: Feast 0.68.0 wrote to and read from Valkey, with `get_online_features` at p99 0.56 ms. Phase 4 showed what Feast does *not* model. It has no streaming aggregation with event-time windows and lateness, no visibility rule by ingest order (ADR 0029), and no corrections. Those live in Flink and in the YAML definitions (ADR 0025).

## Decision

- **The feature definitions YAML is the registry** (names, versions, entities, windows, exactness). It is the single source of truth for both engines.
- **Feast is a consumer**: for training-set retrieval from the offline store and online lookups by other tools. Its feature views are *derived from* the YAML (Phase 7 generates them; nothing is hand-written twice).
- The decision service does not call Feast: it scores the vector in `preauth.enriched`.

## Alternatives considered

| Option | Why not |
|---|---|
| Feast as the source of truth, with streaming features written by Flink as "push sources" | Feast would hold names and types but not the semantics (windows, visibility, lateness); the semantics would still need another home |
| No Feast at all | Loses a standard retrieval API for training and for tools; the spike showed it works with Valkey |
| A managed feature store (Tecton, Hopsworks) | Managed or heavy; out of scope for a 16 GB Tier A (PLAN.md §6) |

## Consequences

- Until Phase 7, Feast is validated by its spike only (`docs/STATUS.md`). The online layout in Valkey (`fv:`, `fw:`) is PULSE's own (ADR 0011). Phase 7 maps Feast views onto it, or onto Feast's own layout with a second writer.

## What would change this

Feast gaining streaming aggregation semantics that can express ADR 0029, or Phase 7 finding that Feast's offline retrieval cannot read the Iceberg tables.
