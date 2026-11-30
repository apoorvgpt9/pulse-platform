# Architecture Decision Records

MADR format ([template](template.md)): context, decision, alternatives, consequences, what would change it.
Numbers are reserved up front so cross-references stay stable; a row without a link is not written yet.

| # | Decision | Phase |
|---|---|---|
| 0001 | Requirement conflicts and how each is resolved | 1 |
| [0002](0002-schema-registry-apicurio.md) | Avro contracts in Apicurio Registry (Confluent-compatible API) | 0 |
| [0003](0003-iceberg-rest-catalog-lakekeeper.md) | Lakekeeper REST catalog on RustFS | 0 |
| [0004](0004-platform-versions-compatibility-matrix.md) | Platform versions: newest fully compatible combination | 0 |
| [0005](0005-tier-b-image-supply-and-kind-on-cgroup-v1.md) | Tier B image supply; kind on cgroup v1 | 0 |
| [0006](0006-resource-budget-and-tier-b-profiles.md) | Resource budget and per-stage Tier B profiles | 0 |
| 0007 | Kafka (KRaft) with Strimzi as the log | 2 |
| 0008 | Effectively once, not exactly once, end to end | 5 |
| 0009 | Flink for stream processing | 4 |
| 0010 | Avro as the contract format | 2 |
| 0011 | Valkey as the online store | 4 |
| 0012 | Feast with a thin in-house feature registry | 4 |
| 0013 | Postgres decision store with a transactional outbox | 5 |
| 0014 | LightGBM, MLflow and SHAP | 6 |
| 0015 | Iceberg on S3 as the offline store and history | 7 |
| 0016 | ClickHouse for real-time analytics | 9 |
| 0017 | Debezium for CDC | 3 |
| 0018 | OpenTelemetry to Tempo, Loki, Prometheus, Grafana | 10 |
| 0019 | kind, Helm, Argo CD app-of-apps, KEDA, Chaos Mesh, cert-manager | 11 |
| 0020 | Security on streams | 11 |
| 0021 | Partition key and hot-key salting | 2 |
| 0022 | Allowed lateness and the correction policy | 4 |
| 0023 | Event-time vs processing-time timers | 8 |
| 0024 | Scoring location: service vs embedded in Flink | 5 |
| 0025 | Feature definitions as a single source of truth | 4 |
| 0026 | Label delay and leakage policy | 6 |
| 0027 | Active–passive regional lease | 14 |
| 0028 | No ML-only rejects | 5 |
| 0029 | Two clocks: ingest-time visibility for point-in-time features | 4 |
| 0030 | Load generation and chaos as code | 1, 12 |
