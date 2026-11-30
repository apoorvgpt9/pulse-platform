# 0008: Effectively once, not exactly once, end to end

- **Status:** accepted (implemented in Phases 3 to 5; B2 re-checks it under chaos in Phase 12)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 5 (details of ADR 0001 C3)

## Context

B2 demands zero lost and zero duplicated decisions, Iceberg rows and notifications under broker, TaskManager and pod kills. B1 demands p99 < 1 s. Kafka transactions cover only Kafka-to-Kafka work. The decision service also writes Postgres and, through the outbox, calls hospitals, and there is no distributed transaction across Kafka, Postgres and HTTP. A transactional Flink sink costs about a checkpoint interval of latency per hop: the Phase 0 micro-benchmark measured p99 1,044 ms with exactly-once versus 17.5 ms with at-least-once at 1 s checkpoints.

## Decision

**Effectively once:** each hop is idempotent or transactional, and every boundary carries a key.

| Hop | Guarantee | Key / mechanism |
|---|---|---|
| hospital → `preauth.requested` | at least once (retry storms) | `request_id`; Flink de-duplicates (7-day state) |
| temporal join → `preauth.validated` | at least once, deterministic | byte-identical on replay |
| request features → `preauth.enriched` | at least once, deterministic | byte-identical on replay |
| **decision service** | **exactly-once boundary** | Postgres upsert keyed `(request_id, decision_version)` with the input's coordinates; decisions produced and input offsets committed in **one Kafka transaction** (`send_offsets_to_transaction`) |
| outbox → hospital | at least once | `notification_id` as `Idempotency-Key`; the receiver de-duplicates |
| corrections, `features.updates`, Iceberg | exactly once | Flink transactional sinks, commits tied to checkpoints (off the latency path) |

The decision service's unit of work is one batch: (1) poll; (2) one Postgres transaction: per input, re-use the stored decision if this offset was processed before, skip if the request already has a decision from another offset (an upstream duplicate), else decide and insert the decision, its explanation and its outbox row; (3) one Kafka transaction: produce the decisions and commit the offsets; (4) mark the rows `published`.

- A crash before (2) commits redoes the batch from scratch.
- A crash between (2) and (3) re-reads the batch and re-emits the stored decisions *byte for byte*. Their first transaction cannot have committed, because the offsets would have committed with it.
- A crash after (3) leaves only the `published` flag unset; on start-up, rows whose input offset is below the committed offset are marked published (the offsets and the decisions committed together).
- A deliberate replay (offsets reset) finds the decisions published and emits nothing.
- The database enforces S1 directly: a partial unique index allows one final decision per request.

`transaction.timeout.ms` is 10 s for the decision service. That is why decisions get a 30 s visibility lag in the feature definitions (ADR 0029).

## Alternatives considered

| Option | Why not |
|---|---|
| Exactly-once Flink sinks on the decision path | Adds about a checkpoint interval per hop; two hops in series cannot meet B1 |
| A distributed (XA / two-phase) transaction across Kafka and Postgres | Kafka does not take part in XA; two-phase commit with a coordinator is slow and fragile |
| Kafka as the only store (no Postgres) | Point lookups by `request_id` for idempotency, explanation (B7) and review need a database; ADR 0013 |
| Decide twice and let consumers de-duplicate | Pushes the problem to every consumer, including hospitals |

## Consequences

- The tests prove it: `tests/integration/test_decisions.py` kills the service (`os._exit`) after the Postgres commit, after producing, and after the Kafka commit, restarts it, and finds exactly one decision per request in the topic and in the database. It also resets the consumer group, replays, and finds no new decisions, rows or notifications (S5).
- Decisions must be deterministic *given the stored row*, not recomputed. The stored Avro bytes are what gets re-emitted.

## What would change this

Kafka gaining participation in external transactions (for example KIP-939, two-phase commit with external coordinators), which would allow one atomic commit across Kafka and Postgres.
