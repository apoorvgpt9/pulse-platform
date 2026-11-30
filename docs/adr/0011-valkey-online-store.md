# 0011: Valkey as the online feature store

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 0 and 4

## Context

Features must be served to readers other than the decision service: the explain API (B7), the review UI, Feast's online API, and dashboards. The decision service itself scores the vector carried in `preauth.enriched` (ADR 0029), so the online store is *not* on the critical path of a decision. It still needs sub-millisecond reads and simple operations.

Spike 5 (Phase 0) measured Feast's `get_online_features` against a local Valkey at p50 0.32 ms and p99 0.56 ms (`docs/_generated/spikes/spike5-feast-valkey.json`).

## Decision

- **Valkey** (BSD-licensed Redis fork), Tier A single process (`maxmemory 512mb`, `noeviction`: a full store fails writes loudly instead of silently evicting features); Tier B in the cluster.
- Two layouts, written by Flink through a pipelined, at-least-once sink (`ValkeySink`, flushed at every checkpoint):
  - `fv:{request_id}`: the request's feature vector, a hash of feature name → value, plus `_feature_set`, `_ingest_time`, `_event_time` and `_late_visibility_exceptions`. TTL 8 days.
  - `fw:{feature_key}`: one hash per materialised window feature; field `{window_start}|{window_end}` → `revision|count|sum|value`. A Lua compare-and-set keeps the highest revision, so a replayed older revision cannot overwrite a newer one. TTL 3 days.
- Writes are idempotent (hash sets of deterministic values), so replays after a failure are harmless (S5).

## Alternatives considered

| Option | Why not |
|---|---|
| Redis | Licence change (no longer BSD); Valkey is protocol-compatible |
| Cassandra / ScyllaDB | Durable and scalable, but heavy for a 16 GB machine, and the online store here is a cache of recomputable data |
| Serving from Flink queryable state | Removed from Flink 2.x and never suited for production serving |
| Reading Valkey on the decision path | Non-deterministic (C5): the value depends on how far Flink had got |

## Consequences

- Losing Valkey loses no data: everything in it can be rebuilt from Kafka (vectors) or features.updates (windows). The chaos experiment "lose the Valkey primary" (Phase 12) checks that decisions continue.
- Two key layouts must stay in sync with their readers (explain API, Feast); they are documented here and in `docs/learn`.

## What would change this

Valkey on the decision path (if ADR 0029 were abandoned), or a memory footprint beyond what a cache tier should hold.
