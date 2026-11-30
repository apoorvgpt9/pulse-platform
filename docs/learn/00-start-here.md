# 00. Start here

> **In one sentence:** these chapters teach real-time streaming systems through one working example, PULSE, a cashless pre-authorisation and fraud decisioning platform for a fictional insurer, and every number they show comes from a run in this repository.

## In one picture

```mermaid
flowchart LR
  subgraph Foundations
    C01[01 The business] --> C02[02 Architecture] --> C03[03 Events and synthetic data]
  end
  subgraph Streaming["Streaming core"]
    C04[04 Kafka] --> C05[05 Schemas and contracts] --> C06[06 CDC and temporal joins]
    C06 --> C07[07 Flink] --> C08[08 Exactly once]
  end
  subgraph Decisions
    C09[09 Features and point-in-time] --> C10[10 Decision service] --> C11[11 ML lifecycle] --> C12[12 Review and SLA timers]
  end
  subgraph Data["History and analytics"]
    C13[13 Lakehouse, replay, backfill] --> C14[14 ClickHouse]
  end
  subgraph Ops["Operations"]
    C15[15 Observability and SLOs] --> C16[16 Kubernetes and GitOps] --> C17[17 Security] --> C18[18 Chaos] --> C19[19 Performance] --> C20[20 Failover]
  end
  Foundations --> Streaming --> Decisions --> Data --> Ops --> C21[21 The seven demos] --> C22[22 Recap and interview stories]
```

## Who this is for

You know batch data engineering: SQL, Spark, a warehouse, scheduled jobs. You are new to streaming: Kafka, Flink, event time, exactly once, feature stores, MLOps, Kubernetes operators, GitOps or chaos engineering. Every term is defined the first time it appears and collected in the [glossary](../glossary.md).

## How each chapter works

Every chapter has the same eight parts, so you always know where to look:

1. **In one sentence**: the idea, if you read nothing else.
2. **In one picture**: a diagram of the idea.
3. **The problem**: a concrete situation at Kestrel Health (fictional) that the idea solves.
4. **How it works**: concepts first, then how PULSE does it, with links to the real files.
5. **See it run**: real output from tests and demos in this repository (`docs/_generated/`).
6. **Why this way**: the architecture decision records (ADRs) and the alternatives rejected.
7. **What breaks if…**: failure modes and how each is detected.
8. **Check yourself**: a few questions, with answers you can unfold.

## The tiers

PULSE runs at three tiers, and the docs always say which one produced a number.

```mermaid
flowchart TB
  A["Tier A: native processes on one machine<br/>(4 cores, 16 GB; process-compose)<br/>most demos and every number unless stated"]
  B["Tier B: Kubernetes in kind (4 nodes)<br/>operators, GitOps, chaos (B2, B5)"]
  C["Tier C: AWS, as validated Terraform only<br/>(never applied; no cloud credentials)"]
  A --> B --> C
```

The classification of every component (verified, validated only, designed only) is in [`docs/STATUS.md`](../STATUS.md). It is the honest map of what was proved and what was not.

## How to run it

```bash
make setup
```

```bash
make local-up
```

```bash
make demo-fast
```

`make setup` installs pinned tools and the Python environment; `make local-up` starts Tier A; `make demo-fast` runs the quick acceptance demos. Chapter 21 walks through all seven demos (B1–B7) and what each proves.

## Where things live

| You want | Look in |
|---|---|
| the business rules and feature definitions | `config/rules/core.yaml`, `config/features/core.yaml` |
| the event contracts | `schemas/avro/<topic>/vN.avsc`, `config/topics.yaml` |
| the stream jobs | `flink/jobs/*` (Java 21, Flink 2.3) |
| the decision service, review API, analytics, explain | `src/pulse/` (Python 3.12) |
| every decision and its reasons | `docs/adr/` (30 records) |
| test evidence | `docs/_generated/` (JSON and charts written by the tests) |
| what to do when an alert fires | `docs/runbooks/` |

A suggested path through the chapters, by what you already know:

```mermaid
flowchart LR
  S[start here] --> B["01 business<br/>02 architecture"]
  B --> K["04 Kafka<br/>05 schemas"]
  K --> F["06 CDC + temporal joins<br/>07 Flink"]
  F --> E["08 exactly once"]
  E --> FE["09 features<br/>10 decisions<br/>11 ML<br/>12 review"]
  FE --> L["13 lakehouse<br/>14 analytics<br/>15 observability"]
  L --> P["16 Kubernetes<br/>17 security<br/>18 chaos<br/>19 capacity<br/>20 failover"]
  P --> D["21 the demos<br/>22 recap + stories"]
  K -.->|know Kafka already?| F
  E -.->|in a hurry?| D
```

## Check yourself

1. Where would you check whether a number in a chapter came from a real run?
   <details><summary>Answer</summary>The "See it run" section names the test and the JSON file in `docs/_generated/` it comes from.</details>
2. What does "Validated only" mean in `docs/STATUS.md`?
   <details><summary>Answer</summary>The artifact is written and statically checked (compiled, linted, validated against its schema), but it was not executed end to end.</details>
