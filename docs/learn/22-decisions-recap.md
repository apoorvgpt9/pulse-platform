# 22. Decisions recap, batch vs streaming, and three interview stories

> **In one sentence:** PULSE's thirty ADRs come down to a handful of ideas (two clocks, keys across every boundary, one definition per fact, operators instead of runbooks, measure before you claim), and this chapter shows how they differ from AS OF's batch guarantees and how to tell the story in a system-design interview.

## In one picture

```mermaid
mindmap
  root((PULSE))
    Two clocks
      event time for windows
      ingest time for visibility
      ADR 0029, 0022
    Keys across boundaries
      request_id + decision_version
      notification_id
      Iceberg commit = checkpoint
      ADR 0008, 0013
    One definition per fact
      config/features
      config/acls.yaml
      config/topics.yaml
      ADR 0025
    Operators, not runbooks
      Strimzi, CNPG, Flink, KEDA
      Argo CD
      ADR 0019
    Measure before claiming
      ground truth
      B1-B7
      STATUS classes
```

## The decisions, grouped

| Theme | Decision | ADR |
|---|---|---|
| Requirements | conflicts made explicit and resolved before building (13 pairs) | 0001 |
| Contracts | Avro, Apicurio, BACKWARD_ + FULL_TRANSITIVE gate | 0002, 0010 |
| Transport | Kafka 4 KRaft (Strimzi at Tier B); `member_token` as the key, salted hospital keys for aggregates | 0007, 0021 |
| State over time | Debezium CDC into a temporal join that speculates and corrects | 0017, 0022 |
| Processing | Flink for stateful stream processing; event-time windows with allowed lateness; processing-time timers on recorded deadlines | 0009, 0022, 0023 |
| Correctness | effectively once: one transactional hop, every other hop idempotent | 0008, 0013 |
| Features | one YAML definition generating online and offline code; Valkey online, Iceberg offline; ingest-time visibility | 0011, 0012, 0015, 0025, 0029 |
| Decisions | scoring in the decision service, rules first, no ML-only rejects, SHAP explanations | 0024, 0028, 0014 |
| ML lifecycle | label-delay and leakage policy; gates for performance, calibration and fairness; shadow deployment | 0026, 0014 |
| Lakehouse | Iceberg via a REST catalog (Lakekeeper), Kappa-style backfill | 0003, 0015 |
| Analytics and ops | ClickHouse for real-time analytics; OpenTelemetry, Tempo, Prometheus, SLOs with burn rates | 0016, 0018 |
| Platform | kind + Argo CD app of apps; resource budget; security per principal | 0005, 0006, 0019, 0020 |
| Resilience | chaos as code with ground-truth reconciliation; active–passive regions with a fenced lease | 0030, 0027 |

## Batch vs streaming: AS OF vs PULSE

AS OF, PULSE's predecessor, was an audit-grade bitemporal lakehouse on batch Spark. It proved "reproduce any past number". PULSE has to prove properties that only exist when data keeps arriving.

| Question | AS OF (batch) guarantees | PULSE (streaming) guarantees |
|---|---|---|
| What was true at time T? | `AS OF` queries over valid and transaction time: exact, after the fact | the temporal join answers *now*, with what is known now; late knowledge produces a **correction** (ADR 0022) |
| Is a number reproducible? | re-run the job on the same snapshot | re-score the logged feature vector with the logged model version: bit for bit (S7, B7) |
| Is each input counted once? | the job reads a snapshot; a re-run overwrites | effectively once across Kafka, Flink, Postgres and HTTP (B2: 0 lost, 0 duplicated under four faults) |
| When is a result final? | when the batch finishes | never "final" by time alone: watermarks and allowed lateness decide when to publish, corrections revise (B3) |
| Online vs offline features | one engine, one code path | two engines from one definition, checked equal point in time (B4: 0 skew on 61,051 vectors) |
| Capacity | a bigger cluster finishes sooner | a too-small cluster falls behind forever: the knee (chapter 19) |
| Failure | re-run the job | recover mid-stream without loss or duplicates (B2), or fail over regions (chapter 20, designed) |

```mermaid
flowchart LR
  subgraph Batch["AS OF: one clock per question, after the fact"]
    S1[(snapshot at T)] --> J1[batch job] --> R1[exact answer]
  end
  subgraph Stream["PULSE: two clocks, answer now, correct later"]
    E[events, possibly late] --> W{watermark passed?}
    W -->|yes| P[publish]
    W -->|late, within lateness| C[publish a correction]
    W -->|beyond lateness| X[side output, counted]
  end
```

## Three interview stories

Each story follows *situation, constraint, design, evidence, what you would change*. They are written to be told in about five minutes.

### Story 1: "Design a fraud check that answers a hospital in under a second, and never twice"

- **Situation.** A hospital desk submits a pre-auth and waits. The insurer must answer quickly, explain the answer, and never send two different answers.
- **Constraint.** Kafka, Flink, Postgres and an HTTP callback cannot share one transaction.
- **Design.** Make one hop transactional and every other idempotent: the decision service consumes a batch, upserts decisions and an outbox in one Postgres transaction keyed by `(request_id, decision_version)`, then produces the decisions and commits its input offsets in one Kafka transaction; the relay delivers notifications at least once with an idempotency key the receiver stores.
- **Evidence.** kill -9 at each point of a batch: 2,270 / 2,270 decided once. B2 at Tier B under four faults: 0 lost, 0 duplicated; B1: p99 174 ms at 10× peak.
- **What I would change.** A long transaction timeout made read_committed consumers stall ~45 s after a TaskManager kill; I would tune it and alert on the last stable offset.

```mermaid
flowchart LR
  I[(enriched requests)] --> D["decide batch"]
  D --> PG[("Postgres: decisions + outbox<br/>one transaction, keyed")]
  PG --> KT["Kafka transaction:<br/>decisions + input offsets"]
  KT --> O[(decisions)]
  PG --> R[relay] --> H["hospital<br/>stores by key"]
```

### Story 2: "Your offline features don't match production. How do you prevent training–serving skew?"

- **Situation.** Models are trained on offline features and served on online features; any difference silently degrades the model.
- **Constraint.** The online side sees events as they arrive (late, out of order); the offline side sees the complete history.
- **Design.** One YAML definition per feature generates both the Flink code and the offline backfill; the online side logs every feature vector it used; the offline reference reproduces what was *visible* at the decision's ingest time (the second clock), not what was true.
- **Evidence.** B4 over 30 simulated days: 61,051 logged vectors equal the point-in-time offline reference, 21 exact features with 0 skew; the Kappa backfill reproduced all of them with 0 differences.
- **What I would change.** The offline reference first pruned history by ingest time and reported 1,414 false skews on a compressed replay; event-time pruning plus a property test fixed it. I would write that property test first next time.

### Story 3: "How do you know your platform survives failures?"

- **Situation.** Every component claims resilience; nobody has counted.
- **Constraint.** The answer must be a number, reproducible, on a laptop-sized cluster.
- **Design.** Faults as code (Chaos Mesh resources), injected on a schedule during a paced replay of a generated day, then reconciliation of every request, lake row and notification against the generator's ground truth, plus recovery time per fault from sampled consumer lag.
- **Evidence.** B2: 2,279 requests, 0 lost, 0 duplicated, lake = topic records exactly, every fault recovered within 120 s.
- **What I would change.** The environment could not inject network delay (no netem); I substituted a partition and recorded the gap. I would also fix the recovery threshold *before* the run; here it was set while analysing it.

## Check yourself

1. Name the two clocks and what each one decides.
   <details><summary>Answer</summary>Event time (when it happened) decides windows and the business meaning; ingest time (when Kafka accepted it) decides visibility: what a decision could have known. ADR 0029.</details>
2. What is the single most important design choice behind "never two answers"?
   <details><summary>Answer</summary>A key carried across every boundary, `(request_id, decision_version)`, enforced by a unique index and checked before every publish; one transactional hop and idempotent others.</details>
3. Why does streaming need corrections when batch does not?
   <details><summary>Answer</summary>Batch answers after all the data is in. Streaming answers before; when late data changes an answer, the only honest move is to publish a revision.</details>
4. What would you measure first on a new streaming platform, and why?
   <details><summary>Answer</summary>The knee: the input rate where latency explodes or input falls behind. Below it the system catches up; above it, it falls behind forever, and every other number depends on which side you are on.</details>
