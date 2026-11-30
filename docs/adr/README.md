# Architecture Decision Records

MADR format ([template](template.md)): context, decision, alternatives, consequences, what would change it.
Numbers are reserved up front so cross-references stay stable; a row without a link is not written yet.

| # | Decision | Phase |
|---|---|---|
| [0001](0001-requirement-conflicts.md) | Requirement conflicts and how each is resolved | 1 |
| [0002](0002-schema-registry-apicurio.md) | Avro contracts in Apicurio Registry (Confluent-compatible API) | 0 |
| [0003](0003-iceberg-rest-catalog-lakekeeper.md) | Lakekeeper REST catalog on RustFS | 0 |
| [0004](0004-platform-versions-compatibility-matrix.md) | Platform versions: newest fully compatible combination | 0 |
| [0005](0005-tier-b-image-supply-and-kind-on-cgroup-v1.md) | Tier B image supply; kind on cgroup v1 | 0 |
| [0006](0006-resource-budget-and-tier-b-profiles.md) | Resource budget and per-stage Tier B profiles | 0 |
| [0007](0007-kafka-kraft-strimzi.md) | Kafka (KRaft) with Strimzi as the log | 2 |
| [0008](0008-effectively-once-end-to-end.md) | Effectively once, not exactly once, end to end | 5 |
| [0009](0009-flink-for-stream-processing.md) | Flink for stream processing | 4 |
| [0010](0010-avro-contracts.md) | Avro as the contract format | 2 |
| [0011](0011-valkey-online-store.md) | Valkey as the online store | 4 |
| [0012](0012-feast-with-thin-feature-registry.md) | Feast with a thin in-house feature registry | 4 |
| [0013](0013-postgres-decision-store-and-outbox.md) | Postgres decision store with a transactional outbox | 5 |
| [0014](0014-lightgbm-mlflow-shap.md) | LightGBM, MLflow and SHAP | 6 |
| [0015](0015-iceberg-offline-store-and-history.md) | Iceberg on S3 as the offline store and history | 7 |
| [0016](0016-clickhouse-real-time-analytics.md) | ClickHouse for real-time analytics, fed by its own Kafka consumers | 9 |
| [0017](0017-debezium-cdc-and-the-temporal-join.md) | Debezium for CDC | 3 |
| [0018](0018-opentelemetry-tempo-prometheus-grafana.md) | OpenTelemetry spans per hop, Prometheus SLO burn-rate alerts, Grafana | 10 |
| [0019](0019-kind-argocd-app-of-apps.md) | Tier B on kind: operators and an Argo CD app-of-apps from in-cluster Gitea | 11 |
| [0020](0020-security-on-streams.md) | Security on streams: a principal per service, mTLS, secrets never in Git | 11 |
| [0021](0021-partition-key-and-hot-key-salting.md) | Partition key and hot-key salting | 2 |
| [0022](0022-allowed-lateness-and-corrections.md) | Allowed lateness and the correction policy | 4 |
| [0023](0023-review-queue-and-sla-timers.md) | SLA timers in processing time on recorded deadlines; first review action wins | 8 |
| [0024](0024-scoring-in-the-decision-service.md) | Scoring location: service vs embedded in Flink | 5 |
| [0025](0025-feature-definitions-single-source-of-truth.md) | Feature definitions as a single source of truth | 4 |
| [0026](0026-label-delay-and-leakage-policy.md) | Label delay and leakage policy | 6 |
| [0027](0027-active-passive-regional-lease.md) | Active–passive regions with a lease and idempotency keys across regions (design) | 14 |
| [0028](0028-no-ml-only-rejects.md) | No ML-only rejects | 5 |
| [0029](0029-two-clocks-ingest-time-visibility.md) | Two clocks: ingest-time visibility for point-in-time features | 4 |
| [0030](0030-load-generation-and-chaos-as-code.md) | Load generation and chaos as code | 1, 12 |
