# 02. Architecture in one picture, then zoomed in

> **In one sentence:** PULSE is a set of small, single-purpose processes joined by Kafka topics: each reads a log, does one job, and writes a log or a store, so every hop can be replayed, measured and tested on its own.

## In one picture

```mermaid
flowchart LR
  subgraph Sources
    HIS[hospital systems<br/>synthetic generator]
    PAS[(policy admin<br/>Postgres)]
    REV[review page + API]
  end
  subgraph Kafka["Kafka (KRaft)"]
    RQ[(preauth.requested)]
    ST[(stay.events)]
    PC[(policy.changes)]
    PV[(provider.status)]
    VA[(preauth.validated)]
    CO[(policy.corrections)]
    EN[(preauth.enriched)]
    FU[(features.updates)]
    DE[(decisions)]
    RA[(reviewer.actions)]
    SA[(sla.actions)]
  end
  subgraph Flink
    TJ[temporal policy join]
    RF[request features]
    WF[window features]
    SL[SLA timers]
    IS[Iceberg sink]
  end
  DS[decision service<br/>rules + LightGBM + SHAP]
  PG[(Postgres<br/>decisions, outbox, review)]
  VK[(Valkey)]
  ICE[(Iceberg on S3)]
  CH[(ClickHouse)]
  MLF[(MLflow)]
  HIS --> RQ & ST
  PAS -->|Debezium| PC
  HIS --> PV
  RQ & PC & PV --> TJ --> VA & CO
  VA & ST & DE --> RF --> EN
  RF --> VK
  ST & VA & DE --> WF --> FU & VK
  EN --> DS
  RA & SA --> DS
  DS --> DE & PG
  MLF --> DS
  DE --> SL --> SA
  REV --> PG --> RA
  RQ & ST & VA & EN & DE --> IS --> ICE
  DE & ST & RQ & VA & EN --> CH
  ICE --> MLF
```

## The problem

The business (Chapter 01) needs a decision in seconds, exact audit trails, replayable history, a governed model and human review, at a volume of about 1,170 events a second at ten times the dev peak, on a 4-core laptop-sized machine at Tier A and on Kubernetes at Tier B. One big service would couple all of that: a slow analytics query or a model upgrade would affect the decision path. The architecture has to isolate failure, scale each part on its own, and let every claim be tested.

## How it works

### Concepts first

- **Event-driven architecture**: components communicate by publishing facts to logs, not by calling each other. A consumer can be added, restarted or replayed without the producer knowing.
- **Derived topics**: a stream job's output is itself a topic (`preauth.validated`, `preauth.enriched`), so each stage has a contract (an Avro schema, Chapter 05) and can be inspected.
- **Tiers**: the same design runs natively (Tier A), on a multi-node Kubernetes cluster (Tier B, kind) and as validated infrastructure-as-code for AWS (Tier C, never applied).

### How it works here

The **decision path** (latency budget p99 < 1 s at 10× peak):

```mermaid
flowchart LR
  A[(preauth.requested)] -->|"temporal join<br/>(policy as of event time)"| B[(preauth.validated)]
  B -->|"request features<br/>(24 features, ingest-time visibility)"| C[(preauth.enriched)]
  C -->|"decision service<br/>(rules, score, explanation)"| D[(decisions)]
  D --> E[outbox -> hospital]
  D --> F[SLA timers]
```

The **topic map** (`config/topics.yaml`; all keyed by `member_token` unless noted):

| Topic | Written by | Read by | Contract |
|---|---|---|---|
| `preauth.requested` | hospitals (generator) | temporal join, Iceberg, ClickHouse | Avro v1 |
| `stay.events` | hospitals | request + window features, Iceberg, ClickHouse | Avro v1 |
| `policy.changes` (compacted) | Debezium | temporal join | Debezium JSON |
| `provider.status` (key `hospital_id`) | provider ops | temporal join (broadcast) | Avro v1 |
| `preauth.validated` | temporal join | request + window features, Iceberg | Avro v1 |
| `policy.corrections` | temporal join (exactly once) | decision service | Avro v1 |
| `preauth.enriched` | request features | decision service | Avro v1 |
| `features.updates` (key feature key, compact + delete) | window features (exactly once) | dashboards, Valkey | Avro v1 |
| `decisions` | decision service (transactions) | SLA timers, features, Iceberg, ClickHouse | Avro v1 |
| `reviewer.actions` | review relay | decision service | Avro v1 |
| `sla.actions` | SLA timers (exactly once) | decision service | Avro v1 |
| `*.dlq` | any consumer | operators | original bytes + reason headers |

The **tier map**:

```mermaid
flowchart TB
  subgraph A["Tier A: native processes (process-compose)"]
    a1[Kafka 4.3 KRaft, 1 broker] --- a2[Flink 2.3 session cluster] --- a3[Postgres, Valkey, RustFS,<br/>Lakekeeper, Apicurio, MLflow, ClickHouse]
  end
  subgraph B["Tier B: kind, 4 nodes (Argo CD app-of-apps)"]
    b1[Strimzi: 3 KRaft nodes, TLS + ACLs] --- b2[Flink Operator + autoscaler] --- b3[CloudNativePG, KEDA, cert-manager,<br/>Chaos Mesh, Prometheus, Grafana]
  end
  subgraph C["Tier C: AWS (Terraform, validated only)"]
    c1[MSK or self-managed Kafka on EKS] --- c2[Managed Flink] --- c3[ElastiCache, S3, RDS]
  end
  A -->|same configs, same tests| B -->|same modules| C
```

## See it run

- `make local-up` starts Tier A (`process-compose.yaml`): Kafka, Flink, Apicurio, Valkey, Postgres, RustFS, Lakekeeper, Kafka Connect, MLflow; ClickHouse, the review API, the decision service, the outbox relay and the notifier start on demand.
- Each acceptance demo (Chapter 21) runs the path end to end: the Phase 8 run decided 2,209 requests, the B4 run 61,051 over 30 simulated days.

## Why this way

- **Rows of PLAN.md §6, each an ADR**: Kafka (0007), Flink (0009), Avro and Apicurio (0010, 0002), Valkey (0011), Postgres + outbox (0013), LightGBM + MLflow (0014), Iceberg + Lakekeeper (0015, 0003), ClickHouse (0016), Debezium (0017), OpenTelemetry (0018), Kubernetes + GitOps (0019).
- **Scoring in a service, not inside Flink** (ADR 0024): the model, its explanation and the Postgres transaction live in one place that can be scaled and upgraded on its own.
- *Rejected: one monolith with an embedded stream library.* It cannot isolate analytics from the decision path or scale stages separately.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a downstream consumer (analytics) falls behind | nothing else slows; its lag grows | per-group consumer lag (Chapter 15) |
| a Flink job restarts | its output pauses, then resumes from the checkpoint; downstream waits | end-to-end latency, B2 |
| the decision service crashes mid-batch | effectively once (Chapter 08) | kill tests, B2 |
| a schema change breaks a reader | the registry and CI reject it before it reaches a topic | B5 (Chapter 05) |

## Check yourself

1. Why is `preauth.enriched` a topic rather than a direct call from Flink to the decision service?
   <details><summary>Answer</summary>A topic decouples their pace and failures, gives the vector a contract, makes it replayable (B4) and inspectable, and lets the service do its effectively-once batch with offsets.</details>
2. Which components write to `decisions`, and why only those?
   <details><summary>Answer</summary>Only the decision service, inside Kafka transactions; reviewers and timers write actions that the service turns into decisions, so one place enforces "one final decision".</details>
3. What is the same across tiers, and what changes?
   <details><summary>Answer</summary>The same configs (topics, schemas, features, rules), code and tests; what changes is how processes are supervised (process-compose, Kubernetes operators, managed services), replication and security.</details>
