# 04. Kafka from zero

> **In one sentence:** Kafka is a replicated, append-only log split into partitions; producers append, consumers read at their own pace by remembering an offset, and transactions let a service publish results and remember its progress as one atomic step.

## In one picture

```mermaid
flowchart LR
  P1[hospital gateway<br/>producer] -->|key = member_token| T
  subgraph T["topic preauth.requested (12 partitions)"]
    direction TB
    p0["partition 0: offsets 0 1 2 3 4 ..."]
    p1["partition 1: offsets 0 1 2 ..."]
    p11["... partition 11"]
  end
  T --> G1["consumer group flink-temporal<br/>(Flink job: 2 tasks share 12 partitions)"]
  T --> G2["consumer group clickhouse-preauth<br/>(its own offsets, its own pace)"]
  T --> G3["Iceberg sink job<br/>(its own offsets)"]
```

One log, many independent readers: each **consumer group** keeps its own offsets, so analytics, the lakehouse and the decision path never slow each other down.

## The problem

Kestrel's hospitals send pre-auth requests at any moment: about 1,170 messages a second at ten times the dev peak (Chapter 03). Five systems need every request: the policy join, the feature jobs, the lakehouse, analytics and audits. If the hospital gateway called each of them directly, one slow system would stall the gateway, a crashed one would lose requests, and adding a sixth reader would mean changing the gateway. A shared, durable log decouples writers from readers in both *time* and *pace*.

## How it works

### Concepts first

- **Topic**: a named stream of records, such as `preauth.requested`. A **record** has a key, a value (bytes), headers and a timestamp.
- **Partition**: a topic is split into ordered, append-only logs. Order is guaranteed **within** a partition, not across partitions. The producer picks the partition by hashing the key, so all records with the same key land in the same partition, in order.
- **Offset**: a record's position in its partition (0, 1, 2, ...). A consumer's progress is just "the next offset to read", per partition.
- **Consumer group**: consumers that share the work. Each partition is read by exactly one member of the group, so 12 partitions allow up to 12 parallel readers. Different groups are independent.
- **Replication**: each partition has a leader and followers on other brokers. The **in-sync replicas (ISR)** are the followers that are caught up. With `acks=all` and `min.insync.replicas=2`, a write is acknowledged only when at least two replicas have it, so one broker can die without losing acknowledged data.
- **KRaft**: Kafka's built-in consensus (Raft) for cluster metadata, replacing ZooKeeper. A few **controller** nodes keep the metadata log; brokers follow it.
- **Retention and compaction**: a topic keeps records for a time (`retention.ms`) or, if *compacted*, keeps at least the latest record per key (for tables like `policy.changes`).
- **Timestamps**: with `message.timestamp.type=LogAppendTime` the broker stamps each record when it appends it. PULSE uses this as the **ingest time** (Chapter 07, ADR 0029).
- **Idempotent producer**: each producer has an id and numbers its records. The broker drops a retried duplicate, so retries never duplicate a record within a partition.
- **Transactions**: a producer with a `transactional.id` can write to many partitions and commit a consumer group's offsets in one atomic step. Consumers with `isolation.level=read_committed` see only committed transactions.

```mermaid
flowchart TB
  subgraph Group["consumer group decision-service"]
    C0[instance 0]
    C1[instance 1]
  end
  subgraph Topic["preauth.enriched: 12 partitions"]
    direction LR
    A0[p0] --- A1[p1] --- A2[p2] --- A3[p3] --- A4[p4] --- A5[p5]
    A6[p6] --- A7[p7] --- A8[p8] --- A9[p9] --- A10[p10] --- A11[p11]
  end
  A0 & A1 & A2 & A3 & A4 & A5 --> C0
  A6 & A7 & A8 & A9 & A10 & A11 --> C1
  note["a third instance would take some partitions over (rebalance);<br/>a 13th instance would sit idle"]
  Group -.-> note
```

### How it works here

- **Every topic is declared in one file**, `config/topics.yaml`: partitions, retention, cleanup policy, key and format. `pulse topics apply` creates and aligns them, and never shrinks partitions. The decision path uses 12 partitions; the dead-letter topics use 3.
- **The key is `member_token`** on the decision path (ADR 0021). All of a member's requests and stay events land in one partition, in order, which the features need. Hot hospitals are handled by salting window keys, not by changing the topic key.
- **Tier A runs one broker** (KRaft combined mode, replication 1) as a native process: `tools/local/kafka.sh`. **Tier B runs three** KRaft nodes under Strimzi (ADR 0007) with replication 3 and `min.insync.replicas=2`.
- **`LogAppendTime` on every topic** (`defaults.config` in `config/topics.yaml`), so ingest time comes from the broker, never from a client clock.
- **Transactions are used in three places**: the Flink sinks that must not duplicate (window features, SLA actions), the temporal join's corrections, and the decision service's batch (Chapter 08).

```mermaid
sequenceDiagram
  participant P as Producer (transactional.id = decision-service-0)
  participant TC as Transaction coordinator
  participant B as Brokers (decisions partitions)
  participant O as __consumer_offsets
  P->>TC: initTransactions (fences older instances with this id)
  P->>TC: beginTransaction
  P->>B: produce D-R1-0, D-R2-0 (uncommitted)
  P->>TC: sendOffsetsToTransaction(preauth.enriched offsets)
  TC->>O: pending offsets
  P->>TC: commitTransaction
  TC->>B: commit markers
  TC->>O: offsets committed
  Note over B: read_committed consumers now see D-R1-0 and D-R2-0
```

## See it run

Measured on the Tier A machine (4 vCPU, 15.7 GiB) in Phase 0 (`tests/load/micro_bench.py`, `docs/_generated/bench/`):

| Benchmark | Result |
|---|---|
| Python producer, 400-byte records, `acks=all`, idempotent, lz4, 6 partitions | **301,722 msg/s** (120.7 MB/s) |
| Python consumer, same topic | **993,911 msg/s** (397.6 MB/s) |
| Produce-to-consume latency at 2,000 msg/s | p50 **4.5 ms**, p99 **12.6 ms**, max 28.0 ms |
| Flink pass-through, at-least-once, 500 msg/s | end to end p50 5.6 ms, p99 17.5 ms |
| Flink pass-through, exactly-once sink, 1 s checkpoints | end to end p50 **539 ms**, p99 1,044 ms |

The last row is why the decision path does **not** use Flink's exactly-once sink: a transactional sink makes records visible only at checkpoint commits, so it adds up to one checkpoint interval of latency (ADR 0008, ADR 0029).

`pulse topics apply` output at Tier A lists every topic it created or aligned; `make schemas-check` then checks every topic's contract (Chapter 05).

## Why this way

- **ADR 0007**: Kafka (KRaft) with Strimzi as the log. *Rejected:* Redpanda (single binary, but Strimzi's operator model and the Flink connector's maturity matter more here); Pulsar (more moving parts: BookKeeper plus brokers).
- **ADR 0021**: the partition key and hot-key salting. *Rejected:* keying by hospital (hot partitions at big hospitals; member features would need a repartition).
- **12 partitions**: enough parallelism for 4 cores with headroom; revisited from the stress test in Phase 13. Partitions can be added but never removed, and adding them moves keys, so start with enough.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a broker dies at Tier B | its partitions elect new leaders from the ISR; producers retry | under-replicated partitions metric; B2 chaos test |
| `min.insync.replicas` cannot be met | `acks=all` writes fail (no silent data loss) | producer errors, alert |
| a consumer is slower than the producers | its lag grows; others are unaffected | consumer lag per group (Phase 10) |
| retention expires before a consumer catches up | it skips data it never read | lag alerts below retention; the Iceberg history keeps everything (Chapter 13) |
| a producer uses its own clock for timestamps | ingest time can go backwards | topics use `LogAppendTime`; contract test |

## Check yourself

1. Why does PULSE key the decision path by `member_token` and not by `request_id`?
   <details><summary>Answer</summary>Member features (history, open stays) need all of a member's events in one place and in order. Keying by member puts them in one partition. Keying by request id would scatter a member's history across all partitions.</details>
2. Two consumer groups read the same topic. Does a slow one delay the other?
   <details><summary>Answer</summary>No. Each group has its own offsets; the log is read, never consumed away.</details>
3. What does `read_committed` hide, and why does the decision path need it?
   <details><summary>Answer</summary>Records of open or aborted transactions. Without it a consumer could act on a decision whose transaction later aborted (it would be re-emitted, a duplicate).</details>
4. Why is a Flink exactly-once Kafka sink slower than an at-least-once one?
   <details><summary>Answer</summary>Its records become visible only when the checkpoint completes and the transaction commits, so latency includes up to one checkpoint interval (measured: p50 539 ms vs 5.6 ms).</details>
5. What happens to keys when partitions are added?
   <details><summary>Answer</summary>The hash maps keys to different partitions, so new records of a key may go elsewhere than its old ones; per-key order across the change is lost. Choose enough partitions up front.</details>
