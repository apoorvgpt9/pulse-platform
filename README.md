# PULSE: real-time cashless pre-auth and fraud decisioning

**PULSE decides a hospital's cashless pre-authorisation request in under a second, exactly once, with an explanation anyone can audit, and keeps doing so while brokers, jobs and pods are killed underneath it.**

It is a teaching-grade, end-to-end streaming platform for a fictional insurer, Kestrel Health, built on synthetic data only: Kafka, Flink, Postgres, Iceberg, ClickHouse, an ML lifecycle with fairness gates, Kubernetes operators and GitOps, chaos experiments, and Terraform for AWS. Every claim below is classified in [docs/STATUS.md](docs/STATUS.md) as verified, validated only, or designed only.

```mermaid
flowchart LR
  subgraph Sources
    H[hospital gateway] -->|pre-auth requests| K1[(preauth.requested)]
    S[hospital systems] -->|stay events| K2[(stay.events)]
    P[(policy admin DB)] -->|Debezium CDC| K3[(policy.changes)]
  end
  subgraph Flink
    TJ[temporal policy join<br/>speculate + correct] --> K4[(preauth.validated)]
    RF[request + window features<br/>event time, allowed lateness] --> K5[(preauth.enriched)]
  end
  K1 --> TJ
  K3 --> TJ
  K4 --> RF
  K2 --> RF
  RF --> V[(Valkey online features)]
  K5 --> DS[decision service<br/>rules + LightGBM + SHAP<br/>Kafka txn + Postgres outbox]
  DS --> K6[(decisions)]
  DS --> PG[(Postgres: decisions,<br/>outbox, review queue)]
  PG --> R[outbox relay] --> HN[hospital notifier]
  K6 --> SLA[Flink SLA timers] --> RQ[review API: first action wins]
  K6 --> ICE[(Iceberg lake via Lakekeeper)]
  K6 --> CH[(ClickHouse analytics)]
  ICE --> BF[Kappa backfill + offline features<br/>+ model training]
```

## The seven demos (PLAN.md §1.1), as measured

| Demo | What it proves | Result | Tier |
|---|---|---|---|
| **B1** fast decisions under load | p99 under 1 s at 10× the dev peak | **PASS**: 7,123 requests at 1,162 msg/s, p99 **174 ms**, per-hop breakdown from 300 traces | A |
| **B2** exactly once under chaos | kill a broker, a TaskManager, a decision pod; cut a broker's network | **PASS**: 2,279 requests, **0 lost, 0 duplicated**; lake = topic exactly; every fault recovered within 120 s | B |
| **B3** windows equal batch | event-time windows with lateness and corrections | **PASS**: every window equals a batch recomputation (0 missing, 0 extra, 0 wrong) | A |
| **B4** online = offline | no training–serving skew over 30 days | **PASS**: 61,051 vectors, **0 skew**; Kappa backfill 0 differences; 54,687 re-scored bit for bit | A |
| **B5** schema evolution, no downtime | v1 → v2 under load; breaking v3 refused | **PASS** at Tier A and B: no restarts, no DLQ growth; v3 refused (409) and the CI gate fails | A, B |
| **B6** two-region failover | region loss with RTO/RPO measured | **Recorded cut** (RAM): MirrorMaker 2 design validated server-side, ADR 0027, runbook | — |
| **B7** explain any decision | inputs, features, rules, model, SHAP, review, trace | **PASS**: 30 random decisions explained; 26/26 model scores reproduced bit for bit | A |

Evidence for each is in [`docs/_generated/`](docs/_generated/); [chapter 21](docs/learn/21-the-seven-demos.md) walks through them.

## Quickstart

Tier A (native processes on one machine, about 4 GiB of RAM):

```bash
make setup
```

```bash
make local-up
```

```bash
make demo-fast
```

Tier B (kind with Argo CD, about 11.5 GiB of RAM as measured; stop Tier A first):

```bash
make local-down
```

```bash
make cluster-up
```

```bash
make e2e-b-smoke
```

```bash
make chaos
```

The full demo in resumable stages of 90 minutes or less: `make demo` (see `make help` for every target).

## Read the docs

Start at [docs/learn/00-start-here.md](docs/learn/00-start-here.md): 23 chapters for a data engineer new to streaming, each with diagrams, real output and questions.

| If you want… | Read |
|---|---|
| the business and the architecture | chapters [01](docs/learn/01-the-business.md), [02](docs/learn/02-architecture.md) |
| Kafka, schemas, CDC, Flink from zero | chapters [04](docs/learn/04-kafka-from-zero.md) to [07](docs/learn/07-flink-from-zero.md) |
| exactly once, features, decisions, ML | chapters [08](docs/learn/08-exactly-once.md) to [12](docs/learn/12-human-review-and-sla-timers.md) |
| lakehouse, analytics, observability | chapters [13](docs/learn/13-streaming-lakehouse-replay-backfill.md) to [15](docs/learn/15-observability-and-slos.md) |
| Kubernetes, security, chaos, capacity, DR | chapters [16](docs/learn/16-kubernetes-operators-gitops.md) to [20](docs/learn/20-two-region-failover.md) |
| the demos and the interview stories | chapters [21](docs/learn/21-the-seven-demos.md), [22](docs/learn/22-decisions-recap.md) |
| why each choice was made | [the ADRs](docs/adr/README.md) (30) |
| what is real and what is not | [docs/STATUS.md](docs/STATUS.md), [docs/VERIFICATION.md](docs/VERIFICATION.md) |

## Status at a glance

| Tier | What it is | State |
|---|---|---|
| A | native processes under process-compose | verified: B1, B3, B4, B5, B7, every integration test |
| B | kind, operators, Argo CD, Chaos Mesh | verified: smoke, B2, B5, Flink and KEDA autoscaling |
| C | AWS (EKS, MSK, Aurora, ElastiCache, S3) | validated only: Terraform fmt/validate/TFLint/Trivy clean; cost estimate |

Cuts and gaps (B6, network delay injection, Feast, Loki) are recorded honestly in [docs/STATUS.md](docs/STATUS.md).

**Paused before the final steps** (2026-11-30): the clean from-zero Tier B rerun, the stress ramp and the fresh-clone verification ([docs/VERIFICATION.md](docs/VERIFICATION.md) is pending). [PROGRESS.md](PROGRESS.md) holds the exact resume checkpoint.

## What's in this repository

```text
config/          one source of truth: topics, ACLs, features, rules, models, SLOs, profiles
schemas/avro/    stream contracts, one directory per topic
src/pulse/       Python: generator, replay, decision service, review, outbox, ML, offline, analytics, explain
flink/           Java 21 Flink jobs: temporal join, features, SLA timers, Iceberg sink, maintenance
infra/local/     Tier A process configuration (process-compose.yaml at the root)
infra/gitops/    Tier B: Argo CD applications, Helm values, platform manifests
infra/strimzi/   Kafka resources rendered from config/
infra/chaos/     Chaos Mesh experiments with hypotheses and measured results
infra/dr/        two-region design (MirrorMaker 2, lease), validated
infra/terraform/ Tier C on AWS, validated only
tests/           unit, property, contract, integration, acceptance (B1-B7), kind, load
tools/           generators, gates, cost model, docs check, kind scripts
docs/            learn/ (23 chapters), adr/ (30), runbooks/, STATUS, VERIFICATION, glossary
```

All data is synthetic; no real people, hospitals or companies appear anywhere.
