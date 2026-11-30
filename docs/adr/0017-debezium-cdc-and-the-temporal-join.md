# 0017: Debezium CDC from an insert-only bitemporal policy store; temporal join with corrections

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 3

## Context

Hard rules need the policy state **as of the request's event time** (PLAN.md §4.2), including endorsements recorded later but effective earlier. Phase 1 showed that a single current-state row cannot represent backdated changes recorded out of order, so the policy admin system keeps **versions** with valid time (`effective_from`) and transaction time (`recorded_at`); a backdated change restates later versions (`generator/policy_admin.py`). Decisions must not wait for skewed clocks (ADR 0001 C4).

## Decision

- The policy admin tables (`policy_versions`, `member_versions`) are **insert-only** (row triggers refuse UPDATE/DELETE); times are epoch-ms `BIGINT`, keeping Debezium's temporal conversions out of the contract.
- **Debezium 3.7.1** (Postgres connector, `pgoutput`, a publication created by the table owner so Debezium needs only `REPLICATION` + `SELECT`) streams both tables into one compacted topic, `policy.changes`, through a `RegexRouter`. Its JSON envelope (no embedded schema) is the contract; the DDL is versioned in `infra/local/postgres/policy_admin.sql`.
- Debezium **heartbeats** go to `__debezium-heartbeat.policyadmin`, declared in `config/topics.yaml` like every other topic.
- The Flink **temporal-policy job** de-duplicates retries by `request_id`, then, keyed by policy, joins each request with the versions *known so far* using the bitemporal rule (greatest `(effective_from, recorded_at, version_no)` with `effective_from <= event_time`), and network status from broadcast state. It emits immediately (`preauth.validated`, at-least-once, deterministic) and emits **corrections** (`policy.corrections`, exactly-once) when a later version changes a recent request's facts. Requests whose policy has not arrived wait up to 30 s, then go out with `policy_found = false` (corrected if it arrives).

## Alternatives considered

| Option | Why not |
|---|---|
| Flink SQL event-time temporal join (`FOR SYSTEM_TIME AS OF`) on a versioned table | Waits for the watermark of both sides (minutes with 5-minute skew), and a single versioned table keyed by policy cannot express restated versions keyed by `(effective_from, recorded_at)` |
| Lookup join against Postgres per request | Couples decision latency to the operational database and cannot see "as of" without the same version logic in SQL; no corrections |
| Confluent's Avro converter for CDC | Confluent Community Licence; Apicurio's converter speaks a different wire format by default (ADR 0010 records the JSON exception) |
| Update-in-place policy table + CDC before/after images | Breaks for out-of-order backdated changes (Phase 1 lesson) |

## Consequences

- Measured (`docs/_generated/phase3/temporal-join-vs-reference.json`): 4,487 requests over two `fast` days, **0 mismatches** against the batch reference after corrections; 15 corrections (8 backdated policy versions, 2 member additions, 5 late suspensions); every planted backdated endorsement that preceded its request was corrected.
- A connector re-registered under the same name **resumes** from its stored offsets and does not re-snapshot (Kafka Connect keys offsets by connector name). Tests and rebuilds use a fresh name and replication slot; stale slots are dropped (a stale slot pins WAL).
- A missing heartbeat topic does not fail the connector: its producer silently blocks on metadata and *all* streamed changes stall behind it. Found by counting `op = c` records, now covered by the topic declaration.
- Bootstrap order matters for noise, not correctness: if requests flow before the job has absorbed the snapshot, many requests are first joined without their member and then corrected (1,443 corrections in one run). Production keeps the job running; the test waits for the job's group lag on `policy.changes` to reach zero.

## What would change this

A policy system that publishes domain events (an outbox) instead of table CDC, or a need to correct already-final decisions (today corrections only re-decide pending cases; ADR 0001 C7).
