# 0004: Platform versions: the newest fully compatible combination

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 0 (PLAN.md rule 13)

## Context

Connectors lag engines. AS OF had to stay on an older Spark because Iceberg's runtime lagged. PULSE has more moving parts: Flink, its Kafka connector, Iceberg's Flink runtime, the Flink Kubernetes Operator, Strimzi and Kafka. The full matrix with sources is in [versions.md](../versions.md).

## Decision

**Flink 2.3.0, flink-connector-kafka 5.1.0-2.3, iceberg-flink-runtime-2.3 1.12.0, Flink Kubernetes Operator 1.16.1, Strimzi 1.3.1, Kafka 4.3.2, Kubernetes 1.37 (kind 0.33.0).** The same Kafka and Flink versions at every tier; the same Flink job jar at every tier.

## Alternatives considered

| Option | Why not |
|---|---|
| Kafka 4.4.0 (newest) | The newest released Strimzi (1.3.1) supports Kafka only up to 4.3.2; 4.4.0 is on Strimzi `main` |
| Flink 2.2.x | No `iceberg-flink-runtime-2.2` exists |
| Flink 1.20 (LTS line) | Supported everywhere, but older; nothing in PULSE needs it, and 2.x is where new state and SQL features land |
| Strimzi from `main` | Not a supported release |

## Consequences

- Flink 2.x API differences apply (no DataSet API; `ParameterTool` moved; `RichFunction#open(OpenContext)`).
- The Kafka connector uses kafka-clients 4.2.0 against 4.3.2 brokers (supported by Kafka's client compatibility policy).
- Kubernetes 1.37 on this cgroup-v1 host needs `failCgroupV1: false` (see ADR 0005).

## What would change this

A Strimzi release supporting Kafka 4.4, or an Iceberg release with a newer Flink runtime; re-run the matrix queries (`docs/versions.md` lists the sources) before upgrading anything.
