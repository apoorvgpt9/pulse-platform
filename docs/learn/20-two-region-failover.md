# 20. Two-region failover

> **In one sentence:** PULSE's design for losing a whole region is active–passive: region B receives region A's streams through MirrorMaker 2 and takes over only after A's fenced lease expires, and the idempotency keys of chapter 08 guarantee that no request gets two final decisions across both regions; on this machine the design is **validated, not executed** (B6 is a recorded cut).

## In one picture

```mermaid
flowchart LR
  subgraph A["Region A (active)"]
    GA[hospital gateway] --> KA[(Kafka A)]
    KA --> FA[Flink jobs] --> KA
    KA --> DA[decision service<br/>holds the lease, epoch 7]
    DA --> PA[(Postgres A)]
  end
  subgraph B["Region B (passive)"]
    KB[(Kafka B)]
    FB[Flink jobs<br/>warm, reading replicas]
    DB[decision service<br/>scaled to 0]
    PB[(Postgres B)]
  end
  KA -->|"MirrorMaker 2<br/>topics + checkpoints<br/>(identity policy)"| KB
  L[("regional lease<br/>holder, epoch, expires_at")]
  DA -->|renew every 5 s, TTL 20 s| L
  DB -. acquires only after expiry .-> L
```

## The problem

A cashless pre-auth platform is a dependency of every hospital desk in the country. If the region running it fails, requests must be decided somewhere else within about a minute, or patients wait. But Kafka replication between regions is asynchronous: region B is always slightly behind, its offsets differ from A's, and for a few seconds both regions might believe they should be deciding. The worst outcome is not downtime; it is a hospital receiving an approval from one region and a rejection from the other.

## How it works

### Concepts first

- **RTO** (recovery time objective): how long the service may be down. **RPO** (recovery point objective): how much recent data may be missing after the switch, here counted in events ([RTO and RPO](../glossary.md#rto-rpo)).
- **Active–passive**: only one region does the work at a time; the other keeps warm copies of the data. **Active–active** shares the work, and pays for it with conflict resolution on every write.
- **[MirrorMaker 2](../glossary.md#mirrormaker2)** copies topics between Kafka clusters with Kafka Connect. Its **checkpoint connector** translates consumer-group offsets from the source cluster's offsets to the target's, so a consumer in B resumes near where A's left off.
- A **lease with a fencing token**: the holder renews a time-limited claim; every change of holder increments an **epoch**, and work stamped with an old epoch is refused. That stops a "zombie" region that comes back after its lease expired.

### How it works here (ADR 0027)

- **The lease** is one row (`infra/dr/lease.sql`): holder, epoch, expiry. The active region renews it every 5 s with a 20 s TTL; the upsert succeeds only for the current holder or after expiry, and increments the epoch when the holder changes. A decision transaction commits only if its epoch is still current.
- **MirrorMaker 2** (`infra/dr/mirrormaker2.yaml`) runs next to region B and replicates the source topics, `decisions`, `policy.changes` and the review and SLA streams, with **IdentityReplicationPolicy** so topic names stay the same in B, exactly-once source tasks, and the checkpoint connector syncing the groups `decision-service` and `flink-*`.
- **Idempotency across regions.** The key `(request_id, decision_version)` and Postgres's one-final-decision index (ADR 0013) are global facts. Before deciding, B checks the replicated `decisions` topic and its own store for the key. A request decided in A whose decision had not reached B is decided again only in B: that is the RPO window, reconciled by key at failback (the earlier final decision stands; the later is recorded as a duplicate attempt, never published).

```mermaid
sequenceDiagram
  autonumber
  participant A as Region A decision service
  participant L as Lease (epoch)
  participant MM as MirrorMaker 2 (A to B)
  participant B as Region B decision service
  participant H as Hospital gateway
  A->>L: renew (holder A, epoch 7) every 5 s
  MM->>MM: replicate topics, translate group offsets
  Note over A: region A fails
  L->>L: no renewal: expires 20 s later
  B->>L: acquire: holder B, epoch 8
  L-->>B: granted, epoch 8
  B->>B: start from MM2's translated offsets
  B->>B: for each request: decided already (replicated decisions, own store)? skip
  H->>B: gateway repointed to region B
  B-->>H: decisions stamped epoch 8
  Note over A: A comes back with epoch 7:<br/>its commits are refused (fenced)
```

```mermaid
stateDiagram-v2
  [*] --> Free
  Free --> HeldA: A acquires (epoch n)
  HeldA --> HeldA: A renews within 20 s
  HeldA --> Expired: no renewal for 20 s
  Expired --> HeldB: B acquires (epoch n+1)
  HeldB --> HeldB: B renews
  HeldB --> HeldA: planned failback: B stops, A acquires (epoch n+2)
  note right of Expired
    A's late writes with epoch n
    are refused from here on
  end note
```

**Targets.** RTO 60 s (the 20 s lease TTL plus consumer start-up); RPO equal to MirrorMaker 2's lag at the moment of failure, measured in events. **Failback** is planned, never automatic: reverse the replication (B to A), let A catch up, stop B at a clean point, reconcile by key, then move the lease back (`docs/runbooks/regional-failover.md`).

## See it run

What ran on this machine is the validation, not the failover:

```text
$ tools/kind/dr-validate.sh
# kubectl apply --dry-run=server (Kubernetes v1.37.0, 2026-11-30T12:33:00Z)
namespace/pulse-b configured (server dry run)
kafkanodepool.kafka.strimzi.io/dual-role created (server dry run)
kafka.kafka.strimzi.io/pulse-b created (server dry run)
kafkauser.kafka.strimzi.io/mirrormaker-b created (server dry run)
kafkamirrormaker2.kafka.strimzi.io/a-to-b created (server dry run)
```

The API server validated region B's Kafka, its node pool, MirrorMaker 2's principal and MirrorMaker 2 itself against the installed Strimzi 1.3.1 schemas. **Why not run it:** a second Kafka cluster and MirrorMaker 2 need about 2 GiB more than Tier B's budget; Tier B alone already used about 11.4 GiB of this 16 GiB machine. PLAN.md's cut order allows exactly this (cut 3: keep the validated design and the runbook), and `docs/STATUS.md` records it. There is no measured RTO or RPO, and no failover timeline chart.

```mermaid
flowchart TB
  subgraph Done["validated here"]
    V1["Strimzi KafkaMirrorMaker2 v1 schema"]
    V2["region B Kafka + node pool"]
    V3["MirrorMaker 2 principal and ACLs"]
    V4["lease SQL"]
  end
  subgraph Next["to measure on a bigger machine or Tier C"]
    N1["kill region A under load"]
    N2["RTO: last decision in A to first in B"]
    N3["RPO: requests in A missing in B"]
    N4["S8: one final decision per request across regions"]
  end
  Done --> Next
```

## Why this way

- **ADR 0027**: active–passive with a fenced lease; idempotency keys across regions; MirrorMaker 2 with checkpoints.
- *Rejected: active–active deciding.* Two regions deciding one request concurrently would need a cross-region transaction per decision, or per-hospital home regions (the "what would change this" of ADR 0027).
- *Rejected: a stretched Kafka cluster across regions.* Synchronous replication puts the inter-region round trip on every write.
- *Rejected: resuming from timestamps instead of translated offsets.* Approximate; the checkpoint connector gives the committed position.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| both regions hold valid leases | two final decisions are possible | impossible by construction: the upsert grants only after expiry and increments the epoch |
| region A is partitioned from you but alive | you may wrongly fail over | runbook step 1: check whether A still renews the lease; never delete it by hand |
| MirrorMaker 2 lags badly before the failure | the RPO window is large: more requests re-decided in B | MirrorMaker 2 replication-latency metrics (an SLO candidate) |
| offsets are reset to "latest" to speed up a failover | requests between the translated offset and the end are never decided | the runbook's "never" list |

## Check yourself

1. Why does region B wait for the lease to expire instead of taking over when it stops hearing from A?
   <details><summary>Answer</summary>Not hearing from A may be B's own network problem. Waiting for the TTL, plus the epoch increment, guarantees that A has stopped renewing and that anything A writes afterwards is fenced.</details>
2. What does the checkpoint connector add over plain topic replication?
   <details><summary>Answer</summary>The translation of consumer-group offsets from A's offset space to B's, so B's decision service resumes near the last committed position instead of at the start or the end of the replicated topic.</details>
3. A request was decided in A two seconds before the failure, and its decision never reached B. What happens?
   <details><summary>Answer</summary>B sees no decision for its key and decides it (the RPO window). At failback both final decisions are reconciled by key: the earlier stands, the later is recorded as a duplicate attempt and never published.</details>
4. Why is the identity replication policy used?
   <details><summary>Answer</summary>So topics keep their names in B (`preauth.requested`, not `a.preauth.requested`); B's services run unchanged. The cost is that one-way replication must be reversed explicitly at failback.</details>
5. What would turn B6 from "validated" into "verified"?
   <details><summary>Answer</summary>Running it: two Kafka clusters with MirrorMaker 2 under load, killing region A, and measuring RTO, RPO and S8 (one final decision per request across both regions) against the ground truth, on a machine with about 2 GiB more memory or at Tier C.</details>
