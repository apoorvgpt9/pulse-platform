# 0027: Active–passive regions with a lease, MirrorMaker 2, and idempotency keys across regions

- **Status:** accepted as a design (Phase 14). B6 is a recorded cut at this machine's size; see `docs/STATUS.md`
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 14

## Context

B6 asks for two regions with replicated topics: kill region A under load, and region B takes over within the recovery-time objective (RTO), with the recovery point (RPO, in events) measured. The hard invariant is that **no request gets two final decisions**, even though both regions' decision services could see the same request at some point. Kafka replication across regions is asynchronous: region B always lags region A a little, and offsets differ between clusters.

## Decision

- **Active–passive.** Exactly one region runs the decision service at a time: the one holding the **regional lease**. The lease is a row in a store both regions can reach, with a fencing token (a monotonically increasing epoch). The holder renews it every 5 s with a 20 s TTL; a decision is committed only if its epoch still matches. In a real deployment the store is DynamoDB global tables (Tier C) or etcd; at Tier B it would be a Postgres row in region B's cluster, reachable from both.
- **MirrorMaker 2** (Strimzi `KafkaMirrorMaker2`) replicates A → B: the source topics and `decisions`, plus the **checkpoint connector**, which translates consumer-group offsets into B's offsets. A failover therefore resumes near the last committed position instead of the start.
- **Idempotency keys hold across regions.** The decision key `(request_id, decision_version)` and the database's one-final-decision index (ADR 0013) are global facts: before deciding, region B's service checks the replicated `decisions` topic and its own store for that key. A request decided in A that B has not seen yet is re-decided only if its decision never arrived in B. That is the RPO window, and after failback it is reconciled by key (the earlier final decision wins; the later is recorded as a duplicate attempt, never published).
- **Failover**: A's lease expires (20 s), B's decision service acquires the lease with epoch + 1 and starts from the translated offsets. **Failback** is planned: B stops at a checkpoint, MirrorMaker reverses (B → A), A catches up, and the lease moves back.
- RTO target 60 s (lease TTL plus consumer start); RPO target: the MirrorMaker lag at the moment of failure, measured in events.

## Alternatives considered

| Option | Why not |
|---|---|
| Active–active decisions | Two regions deciding the same request concurrently would need a cross-region transaction per decision |
| Stretched Kafka cluster across regions | Synchronous replication across regions puts WAN latency on every write |
| Offsets by timestamp lookup instead of checkpoints | Approximate; the checkpoint connector gives the translated committed offset |

## Consequences

- The failover runbook (`docs/runbooks/regional-failover.md`, Phase 14) is the procedure; the design is validated as manifests, not executed, at this machine's size: two Kafka clusters plus MirrorMaker 2 need about 2 GiB more than Tier B's budget allows (ADR 0006, `dr` add-on).
- The invariant "no two final decisions" rests on the key checks and the lease's fencing token, not on Kafka replication being complete.

## What would change this

A business need for active–active (then per-hospital home regions, so each request has exactly one deciding region), or a managed global table with conditional writes as the decision store.
