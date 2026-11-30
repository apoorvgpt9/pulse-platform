# 0013: Postgres decision store with a transactional outbox

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 5

## Context

Every decision needs a durable, queryable record: for idempotency (has this request been decided? from which input offset?), for the explain API (B7), for the review queue (Phase 8) and for audit. Hospitals must be notified of every decision exactly once from their point of view, but an HTTP call cannot join a database transaction.

## Decision

- **Postgres** (`pulse` database; CloudNativePG at Tier B), schema in `infra/local/postgres/pulse.sql`:
  - `decisions`, keyed `(request_id, decision_version)`, holding the input's `(topic, partition, offset)` (unique), the decision as produced (Avro bytes, re-emitted unchanged), the explanation (logged features with versions, rules fired, score, model name/version/SHA-256, SHAP top-k, trace id, input coordinates) and a `published` flag;
  - a **partial unique index** `decisions_one_final ON (request_id) WHERE is_final`: S1 (at most one final decision per request) is enforced by the database, not only by code;
  - `outbox`, keyed by `notification_id`, written **in the same transaction** as its decision. A decision exists if and only if its notification is queued.
- An **outbox relay** claims pending rows (`FOR UPDATE SKIP LOCKED`, so several relays can run), POSTs each with `Idempotency-Key: <notification_id>`, and marks it delivered. Delivery is at least once; the receiver (the hospital notifier simulator in Tier A) stores each key once and counts repeats.
- Writes are idempotent (`ON CONFLICT DO NOTHING` on natural keys).

## Alternatives considered

| Option | Why not |
|---|---|
| State only in Kafka (compacted decisions topic) | No point lookups or secondary indexes for idempotency, review and explanation; ADR 0008 |
| Debezium on the outbox table instead of a polling relay | Elegant (one CDC pipeline already exists) and a good Tier B upgrade, but adds a Kafka hop before the HTTP call; the polling relay is simpler to test in-process |
| Calling hospitals directly from the decision service | A crash between the call and the commit either loses or duplicates the call |

## Consequences

- `tests/integration/test_decisions.py` crashes the relay after 25 deliveries without marking them. The redelivered notifications are absorbed: each is stored once, and the delivery count shows the repeats.
- The relay holds row locks while it POSTs (fine for the simulator); production would lease rows instead.

## What would change this

A notification volume where polling is too slow (switch the relay to CDC on the outbox table).
