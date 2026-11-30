# Status: what is verified, validated or only designed

> **In one sentence:** this page classifies every component honestly (PLAN.md rule 5) and lists shortcuts and cuts; it is updated at the end of every phase.

**Tiers:** A = native processes (process-compose) · B = kind multi-node · C = two regions / cloud.
**Classes:** **Verified (A/B/C)** = ran and its tests passed at that tier · **Validated only** = written and statically checked, not executed · **Designed only** = a document or config, no running code.

_Last updated: Phase 0 (2026-11-30)._

| Component | Class | Evidence |
|---|---|---|
| Kafka 4.3.2 KRaft (tarball), transactions | Verified (A) | spike 1 |
| Flink 2.3.0 session cluster (Tier A) | Verified (A) | micro-benchmarks, spike 2 |
| Flink → Iceberg via Lakekeeper and Polaris on RustFS, read by pyiceberg | Verified (A) | spike 2 |
| Apicurio 3.3.6 compatibility enforcement (and Karapace 6.2.4 for comparison) | Verified (A) | spike 4 |
| Feast 0.68 push/read on Valkey | Verified (A) | spike 5 |
| kind 0.33 / Kubernetes 1.37 multi-node with registry mirrors | Verified (B) | spikes 3, 6, 7 |
| Flink Kubernetes Operator 1.16.1 | Verified (B) | spike 3 |
| Chaos Mesh 2.8.9 pod-kill | Verified (B) | spike 6 |
| Argo CD 3.6.3 sync from in-cluster Gitea | Verified (B) | spike 7 |
| Everything in Phases 1–18 | not started | — |

## Shortcuts (rule 4)
_None yet._

## Cuts (PLAN.md §12)
_None yet._
