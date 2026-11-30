# 0007: Apache Kafka (KRaft) as the log; Strimzi on Kubernetes

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 0 and 2

## Context

PULSE needs a durable, replayable, partitioned log with per-key ordering, transactions (the exactly-once boundary in ADR 0001 C3), consumer groups that rebalance on failure, and cross-cluster replication for B6. Spike 1 verified transactions and `send_offsets_to_transaction` on the Apache tarball in KRaft mode.

## Decision

- **Apache Kafka 4.3.2 in KRaft mode** (no ZooKeeper) at every tier: one combined broker+controller process at Tier A, three dual-role nodes managed by **Strimzi 1.3.1** at Tier B.
- Topics are declared once in `config/topics.yaml`; `pulse topics apply` aligns Tier A, and `tools/gen_strimzi.py` renders Strimzi `KafkaTopic` resources for Tier B.
- Source topics use `message.timestamp.type=LogAppendTime`: the broker stamps **ingest time**, the transaction-time clock of ADR 0029.
- Replication factor 3 with `min.insync.replicas=2` at Tier B (Tier A: 1/1); producers are idempotent with `acks=all`; consumers on the decision path read `read_committed`.
- Retention: 7 days for decision-path topics, 3 days for `stay.events`, compaction for `policy.changes` (CDC of insert-only version tables, so compaction keeps every version) and `features.updates` (latest revision per window). History beyond retention lives in Iceberg (ADR 0001 C1).
- Every consumer that can fail to parse a message sends it to `<topic>.dlq` with a reason code in headers (`pulse-dlq-reason`, source coordinates) rather than blocking its partition.

## Alternatives considered

| Option | Why not |
|---|---|
| Redpanda | Excellent latency and a single binary, but several features PULSE leans on (tiered storage, some security and replication features) sit behind its enterprise licence (unverified, from training knowledge; checked only by reading licence notes), and MirrorMaker 2 / Strimzi operability would be lost |
| Apache Pulsar | Separate storage (BookKeeper) and brokers: more moving parts than this machine can afford; weaker transactional consumer-producer story for our Python service |
| Kafka with ZooKeeper | Removed in Kafka 4.x |
| Plain Kafka manifests on Kubernetes | Strimzi gives rolling upgrades, certificates, users/ACLs and MirrorMaker 2 as resources, which GitOps needs |

## Consequences

- KRaft combined mode is fine for Tier A but not production: production separates controllers.
- `LogAppendTime` means producers cannot set the record timestamp; the producer's clock lives in `event_time` inside the payload.
- Strimzi 1.x serves only the `kafka.strimzi.io/v1` API, so every manifest uses it.

## What would change this

A managed Kafka in production (MSK, Phase 15 Terraform) keeps the same client contracts; a need for sub-millisecond p99 might reopen Redpanda.
