# 0021: Partition by member token; salt hot hospital keys inside Flink

- **Status:** accepted (salting implemented in Phase 4; counts revisited after Phase 13's stress results)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 2

## Context

S3 requires that, for every member, decisions are processed in event-time order. Kafka orders only within a partition, so all of a member's events must share a key. Hospital-level features need every partition, and hospital sizes are heavy-tailed (the generator draws them from a lognormal; a few hospitals are much busier), so a plain `keyBy(hospital_id)` can overload one Flink subtask.

## Decision

- **Kafka key = `member_token`** for every member-scoped topic (requests, stay events, validated, enriched, decisions, reviewer and SLA actions, labels). Same partition count (12) on co-processed topics, so partition *p* of each holds the same members.
- `provider.status` is keyed by `hospital_id`; `policy.changes` by the table's primary key; `features.updates` by `feature_key`.
- In Flink, hospital aggregates over the high-volume stream use **salted keys** `hospital_id#k` with `k = hash(event id) mod S`, then a second keyed step re-aggregates the partials by `hospital_id` (`SaltMerge`). Aggregates are sums and counts, so partials combine exactly. As built in Phase 4, `S` is per window feature (`salt: 4` for `hospital_interim_billed_1h` in `config/features/core.yaml`) and applies to every hospital; a per-hospital `S` above a volume threshold is designed only.
- Partition count starts at 12 (enough parallelism for 4 cores with headroom); Phase 13 records the stress results and revisits it.

## Alternatives considered

| Option | Why not |
|---|---|
| Key by `hospital_id` | Hot hospitals become hot partitions, and per-member order would be lost |
| Key by `request_id` | Spreads load perfectly but destroys per-member ordering (S3) |
| Random partitioning | Same problem, plus no co-partitioning |

## Consequences

- Increasing partitions later re-maps members to partitions; it must happen with consumers drained (runbook), because per-member ordering holds only within one partition.
- The salt count is configuration, so a newly hot hospital can be rebalanced without code changes.

## What would change this

Phase 13 measuring a different knee, or a member-level hot key (a single member with extreme volume would indicate fraud, and is detected rather than balanced).

## Addendum (Phase 13, measured 2026-11-30)

**Partition count: 12 is kept.** The stress ramp's knee (60x the dev peak) comes from CPU on one machine, not from partitions: every step kept up with its offered input, and all 25,777 requests were decided. Twelve partitions leave room for the 4 decision-service replicas KEDA scales to and for Flink parallelism up to 12. The national peak (about 1,110 msg/s) is about a quarter of the rate that held the budget on one machine, so national needs more memory for state, not more partitions (chapter 19). Revisit if a hot hospital shows subtask skew; the salting of hospital aggregates is unchanged.
