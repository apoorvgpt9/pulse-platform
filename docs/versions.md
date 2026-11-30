# Versions and the compatibility matrix

> **In one sentence:** PULSE runs the newest combination in which every streaming component *officially* supports every other one (PLAN.md rule 13), verified against registries and release metadata on **2026-11-30**.

Pins live in machine-readable files; this page explains them:

| What | Where it is pinned | How it is verified |
|---|---|---|
| Binaries, tarballs, charts, extra jars | [`tools.lock.json`](../tools.lock.json) (SHA-256 per artifact) | `tools/fetch.py` checks each download against the lock and, where upstream publishes one, against the upstream checksum (`.sha512`, `.sha256`, `.sha1`) |
| Python packages | [`uv.lock`](../uv.lock) | `uv sync --locked` |
| Java libraries | [`flink/gradle/libs.versions.toml`](../flink/gradle/libs.versions.toml) | Gradle resolution |
| Container images | [`infra/images.txt`](../infra/images.txt) | `tools/check_images.sh` → [`_generated/images-check.txt`](_generated/images-check.txt) (all 34 present) |

## The streaming compatibility matrix (rule 13)

AS OF had to stay on an older Spark because Iceberg's Spark runtime lagged behind. The same trap exists here: connectors and operators lag Flink and Kafka releases. Each cell below was checked at the source named in the last column.

| Component | Newest released | Chosen | Supports | Source (opened 2026-11-30) |
|---|---|---|---|---|
| **Apache Flink** | 2.3.0 | **2.3.0** | — | `downloads.apache.org/flink/` lists flink-2.3.0 |
| **flink-connector-kafka** | 5.1.0-2.3 | **5.1.0-2.3** | Flink 2.3 (artifact suffix); built with kafka-clients **4.2.0** | Maven Central `maven-metadata.xml`; `flink-connector-kafka-parent-5.1.0-2.3.pom` |
| **iceberg-flink-runtime** | 1.12.0 | **iceberg-flink-runtime-2.3:1.12.0** | Flink 2.3. *There is no `-2.2` runtime at all*, so Flink 2.2 was never an option | Maven Central directory listing of `org/apache/iceberg/iceberg-flink-runtime-2.{0,1,2,3}` |
| **Flink Kubernetes Operator** | 1.16.1 | **1.16.1** | Flink 1.19–2.4 "Supported", Kubernetes ≥ 1.21 | `docs/content/docs/deployment/compatibility.md` and `FlinkVersion.java` on branch `release-1.16` |
| **Apache Kafka** | 4.4.0 | **4.3.2** | — | `downloads.apache.org/kafka/` |
| **Strimzi** | 1.3.1 (2026-11-04) | **1.3.1** | Kafka 4.2.0–**4.3.2** (default 4.3.2), Kubernetes ≥ 1.32. Kafka 4.4.0 is only on Strimzi `main` | `kafka-versions.yaml` and `CHANGELOG.md` at tag `1.3.1`; Strimzi Helm index |
| kafka-clients (inside the Flink connector) | — | 4.2.0 | Talks to 4.3.2 brokers: Kafka clients and brokers are bidirectionally compatible from 2.1 on (KIP-896 floor) | Kafka upgrade notes (unverified detail, from training knowledge) |
| **Kubernetes (kind)** | kind 0.33.0 → node v1.37.0 | **kind 0.33.0, Kubernetes 1.37.0** | Strimzi needs ≥ 1.32, the operator ≥ 1.21 | `pkg/apis/config/defaults/image.go` at kind tag `v0.33.0` |

**Why Kafka 4.3.2 and not 4.4.0:** the newest Kafka that the newest *released* Strimzi supports is 4.3.2. Running 4.4.0 at Tier A and 4.3.2 at Tier B would break "one code path"; running Strimzi from `main` would break "officially supported". So both tiers run Kafka 4.3.2.

**Why Flink 2.3.0 and not 2.2.x:** 2.3.0 is the newest Flink, and every piece supports it: the Kafka connector (`5.1.0-2.3`), Iceberg (`iceberg-flink-runtime-2.3:1.12.0`) and the operator (`v2_3` is in its supported list). Flink 2.2 has no Iceberg runtime at all.

```mermaid
flowchart TB
  F[Flink 2.3.0] --- K[flink-connector-kafka 5.1.0-2.3<br/>kafka-clients 4.2.0]
  F --- I[iceberg-flink-runtime-2.3 1.12.0]
  F --- O[Flink K8s Operator 1.16.1<br/>supports 1.19 to 2.4]
  K --- B[Kafka 4.3.2 brokers]
  S[Strimzi 1.3.1<br/>Kafka 4.2.0 to 4.3.2] --- B
  S --- KN[Kubernetes 1.37 on kind 0.33]
  O --- KN
  I --- R[Lakekeeper 0.15.1<br/>Iceberg REST]
  R --- P[pyiceberg 0.12.0]
```

## Everything else (chosen versions)

| Area | Choice | Notes |
|---|---|---|
| Schema registry | **Apicurio Registry 3.3.6** (KafkaSQL storage, Confluent-compatible API) | Spike 4; Karapace 6.2.4 was the alternative ([spikes.md](spikes.md)) |
| Iceberg REST catalog | **Lakekeeper 0.15.1** | Spike 2; Apache Polaris 1.9.1 also passed |
| Object storage | **RustFS 1.0.7** (S3 API) at both tiers | The MinIO community image disappeared during AS OF |
| CDC | **Debezium 3.7.1.Final** (Postgres connector plugin) | Kafka Connect from the Kafka 4.3.2 tarball at Tier A |
| Online store | **Valkey** 7.2.14 (Ubuntu package) at Tier A, **9.2.1** image at Tier B | `download.valkey.io` is blocked here; PULSE uses only commands present in both |
| Postgres | 16.15 (Ubuntu) at Tier A, CloudNativePG 1.30.2 + `postgresql:16.15` at Tier B | Same major and minor |
| ClickHouse | **26.8.51.4 (LTS)** | static binary at Tier A, same version image at Tier B |
| Feature store | **Feast 0.68.0** on Valkey (spike 5) | |
| ML | LightGBM 4.7.0, SHAP 0.54.1, MLflow 3.18.0, scikit-learn 1.9.1 | pandas resolves to 2.3.3 because MLflow/Feast cap it below 3 |
| Python core | Python 3.12.3, confluent-kafka 2.16.2, fastavro 1.13.1, pyiceberg 0.12.0, duckdb 2.0.1, numpy 2.5.5, pyarrow 26.0.1 | from `uv.lock` |
| Java build | Gradle 9.9.3, Spotless 8.12.0 + google-java-format 2.0.0, Error Prone 2.53.0, Shadow 9.6.1, JUnit 5.14.5, AssertJ 3.27.7 | |
| Java runtime libs | Avro **1.11.4** (the version Flink 2.3.0 itself builds with), t-digest 3.3, valkey-java 5.5.0, OpenTelemetry 1.68.0, Hadoop client 3.4.3 (in Flink's `lib/`) | |
| Platform | process-compose 1.124.0, kind 0.33.0, kubectl 1.37.3, Helm 3.22.1, Argo CD 3.6.3 (chart 10.20.0), Chaos Mesh 2.8.9, KEDA 2.21.1, cert-manager 1.21.3, Gitea 28.4.0 | Helm 3 rather than 4 so every chart's documented install path applies unchanged |
| Observability | Prometheus 3.16.0, Grafana 13.3.2, Tempo 2.10.10, Loki 3.7.11, OTel Collector contrib 0.166.0 | Tempo 3.1.1 exists; 2.10 is used until Phase 10 proves 3.x in monolithic mode |

## Conflicts found by actually resolving

These were found by running the resolver or the build, not by reading release notes:

1. **MLflow 3.x requires `cachetools<8`.** The first `uv sync` failed with an explicit conflict; PULSE pins `cachetools>=5.5,<8`.
2. **google-java-format 1.37.0 does not work inside Spotless 8.12.0** (`InvocationTargetException`). Spotless's own default, 2.0.0, works and is pinned.
3. **Flink 2.x moved `ParameterTool`** from `org.apache.flink.api.java.utils` (the removed DataSet module) to `org.apache.flink.util`.
4. **Iceberg on Flink needs Hadoop classes in Flink's `lib/`**, not in the job jar: Flink loads `org.apache.hadoop.*` parent-first by default, so a bundled copy is invisible (`NoClassDefFoundError: org/apache/hadoop/conf/Configuration`).
5. **Overriding `env.java.opts.all` replaces Flink's whole list of JDK module opens.** Dropping `--add-opens java.base/java.nio` made Kryo fail to serialise Iceberg commit messages, so every checkpoint failed silently into a restart loop. PULSE copies Flink's default list and appends to it.
6. **pyiceberg supports S3 remote signing only through fsspec (`s3fs`)**, which Lakekeeper uses by default; `pyiceberg[s3fs]` is required.
7. **confluent-kafka's registry client needs its `avro,schemaregistry` extras** (authlib, attrs, ...).
