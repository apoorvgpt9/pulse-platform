# PULSE: build plan for an autonomous implementation session

> **For the human:** put this file at the root of an empty repository as `PLAN.md`, start a session in that repository, and send the kickoff prompt from the bottom of this file. Nothing else is needed.
>
> **For the implementing agent:** this file is your whole brief. Nobody will answer questions. Read all of it before writing code, then follow §2 (operating rules) for the entire run.

---

## 1. Mission

Build **PULSE**, a real-time decisioning platform for a fictional Indian health insurer. It handles **cashless pre-authorisation and fraud detection**, running on a real multi-node Kubernetes cluster. Its core promise:

> **Every decision is made within seconds, exactly once, from features that are provably the same online and offline, and can be explained and replayed later. The platform keeps working through broker, node and region failures.**

PULSE is the sequel to a batch project, AS OF (an audit-grade bitemporal lakehouse). AS OF proved "reproduce any past number". PULSE proves the harder streaming properties that AS OF never exercised:
- event time
- exactly-once processing across systems
- stateful stream processing
- online and offline feature parity
- ML in production
- backpressure and autoscaling
- chaos testing
- multi-region failover
- **genuinely distributed execution** (AS OF ran Spark on one machine only)

Two goals carry equal weight:

1. **Implementation.** Enterprise-grade, end to end, tested, measured. You are acting as an enterprise architect: every significant choice gets an Architecture Decision Record (ADR) with the alternatives you rejected.
2. **Teaching documentation.** The owner is **starting from scratch** on streaming, Kafka, Flink, feature stores, MLOps and Kubernetes operators. They will learn the whole system from your README and `docs/`. Full of diagrams, every term defined, every decision explained. See §11.

### 1.1 Acceptance demos (the definition of done)

Each one is an automated test in `tests/acceptance/` and a step in `make demo`:

| ID | Demo | Passes when |
|---|---|---|
| **B1** | **Fast decisions under load.** Replay a realistic day at 10× its peak rate. | The p99 latency from a pre-auth request event to a decision event stays within the budget set in Phase 0 from the measured hardware (target: p99 < 1 s for the automated path at 10× peak on a 4-core, 16 GB machine). The latency histogram, a per-hop breakdown (from traces) and a throughput chart are generated. |
| **B2** | **Exactly once under chaos.** During load: kill a Kafka broker, kill a Flink TaskManager, kill a decision-service pod, and inject 2 s network delay into one broker. | Against the generator's ground truth: **zero lost and zero duplicated** decisions, Iceberg rows and notifications. Consumer lag recovers within the stated recovery time. A chart shows lag and throughput through each fault. |
| **B3** | **Event time is correct.** Events arrive out of order and late, up to the allowed lateness. Some arrive later still. | Every windowed feature Flink computes equals a batch recomputation over the same events. Events beyond the allowed lateness go to a side output and produce a correction event, and the corrected feature equals the batch value. |
| **B4** | **Online equals offline, and history can be replayed.** Train a challenger model on the offline store, then backfill 30 days of history through the same feature code. | Point-in-time-correct offline features equal the online features **logged at decision time**: zero skew for exact features, within a stated tolerance for approximate sketches. Re-scoring any past decision from its logged feature vector and model version gives a **bit-identical** score. The shadow champion vs challenger comparison is reported. |
| **B5** | **Schema evolution with no downtime.** A producer moves a topic from schema v1 to v2 (a compatible change) under load. A breaking v3 is attempted. | v2 rolls out with no consumer restart and no dead-letter growth. v3 is rejected by the schema registry **and** by a CI contract check before merge. |
| **B6** | **Regional failover.** Two regions with replicated topics. Kill region A under load. | Region B takes over within the recovery time objective (RTO). The recovery point (RPO, in events) is measured and within budget. **No request gets two final decisions** (idempotency keys hold across regions). The failback runbook is executed. |
| **B7** | **Explain any decision.** Pick a random decision from yesterday. | The explanation record shows input event offsets, the feature vector with feature versions, the model version and hash, the rules that fired, the score, the top contributing features (SHAP), the human reviewer actions, and the latency per hop with a trace link. All of it is reproducible by B4's re-scoring. |

### 1.2 Non-goals

- No real company, insurer, hospital, TPA (third-party administrator) or person. All data is synthetic.
- No real cloud spending. Cloud infrastructure-as-code is written and validated, **never applied**. No cloud credentials are used.
- The ML model need not be accurate on real fraud. It must be honestly evaluated on the synthetic ground truth, monitored, and governed.
- No production front end beyond tools that already exist (Grafana, the Flink UI, Argo CD, MLflow, a Kafka UI) plus one small review-queue page.

---

## 2. Autopilot operating rules (follow all of them for the whole run)

Rules 1–12 repeat the AS OF build's rules, which worked. Rules 13–20 are **lessons from that build**: follow them too.

1. **Never ask the human anything.** When something is ambiguous, choose what an experienced enterprise architect would choose, record it in `docs/ASSUMPTIONS.md` (assumption, why, how to change it), and continue.
2. **Durable memory.** Create `PROGRESS.md` first. It holds the phase checklist, the current phase, what was verified (with the command), blockers, environment facts and the next action. Update it at the end of every phase and before any long-running command. After any context reset, **read `PROGRESS.md` and `git log` before anything else**.
3. **Commit cadence.** Commit at least once per phase with conventional commit messages, and push after every phase. Use `build/pulse-v1`. If the session forces another branch name, use that branch and record it. Open a pull request only if the session's policy allows it. Otherwise record why in `PROGRESS.md`.
4. **Timeboxes.** Each phase has one (§12). If a task is still blocked after about three genuinely different attempts or 30 minutes, take the smallest honest fallback, mark it `# shortcut: <limit>, <when to upgrade>`, add it to `docs/STATUS.md`, and move on. Never skip silently.
5. **Verify before you claim.** `docs/STATUS.md` classifies every component as one of:
   - **Verified (Tier A/B/C)**: it ran and its tests passed at that tier
   - **Validated only**: written and statically checked, but not executed
   - **Designed only**: there is a document or config, but no running code
6. **No fabricated output.** Every number, log excerpt or chart in the docs comes from a real run captured by `make docs-snippets` into `docs/_generated/`.
7. **Verify versions; don't pin them from memory.** Check registries before you depend on anything. Pin exact versions in `docs/versions.md` with the date. Jars and binaries are pinned by SHA-256 in a `tools.lock.json`.
8. **Long commands** run in the background with a log file. Never block for hours on one foreground command.
9. **Sources.** Regulatory statements (IRDAI cashless timelines, the DPDP Act 2023 and its Rules) carry a link and an "opened on" date, or the label "(unverified, from training knowledge)". Decision rules are **synthetic and parameterised**.
10. **Privacy hygiene.** Synthetic personal data only (visibly fake phone numbers, `example.com` emails, invented hospital names marked "(synthetic)"). No secrets in git; gitleaks runs in CI. No real employer, person or company names.
11. **Subagents.** You may delegate well-briefed independent work: documentation drafts from finished code, fixtures, reviews. Documentation-drafting subagents should use Sonnet, and you review their output against the code. Core design and code in Phases 3–9 stay with you. Two writers never edit the same files at once.
12. **Quality bar.** Python 3.12 (`ruff`, `mypy --strict`, `pytest`). Java 21 for Flink jobs (Gradle, Spotless, Error Prone, JUnit 5, plus Flink's `MiniCluster` and test harnesses). Every invariant in §8 is tested.
13. **Check version compatibility before any code.** Connectors lag engines: AS OF had to stay on an older Spark because Iceberg's runtime lagged behind. In Phase 0, build a matrix of {Flink, flink-connector-kafka, iceberg-flink-runtime, Flink Kubernetes Operator, Strimzi, Kafka} and choose the **newest combination where every piece officially supports every other**.
14. **Check that container images exist before you use them.** The MinIO community image disappeared during the AS OF build (RustFS replaced it). Run `docker manifest inspect` for every image in Phase 0, and record the fallbacks.
15. **Background jobs may be killed after about 2 hours.** Every long workload (load tests, backfills, the demo) must be resumable from checkpoints and split into chunks of under 90 minutes.
16. **Memory is the scarce resource.** AS OF was killed for running out of memory when two JVMs ran at once on 15 GB. Phase 0 measures CPU and RAM and writes a **resource budget** (memory requests and limits for every pod or process). Never run two heavy workloads at once. Size the cluster to fit, and record it.
17. **Docker may need starting by hand** (`nohup dockerd > <log> 2>&1 &`) in a cloud container. Probe for it; never assume.
18. **Set performance budgets from measurements.** In Phase 0, measure a micro-benchmark (Kafka producer and consumer rates, a trivial Flink job's latency) and derive the B1 targets from it. Write those into `docs/ASSUMPTIONS.md` before you build, so you don't miss a target that was never feasible (AS OF ran 88.7 minutes against a 40-minute target).
19. **Resolve conflicting requirements in writing before you build.** AS OF's raw-zone retention silently limited its replay promise. Before Phase 3, write `docs/adr/0001-requirement-conflicts.md`. List every pair of promises in this plan that pull against each other (for example: Kafka retention vs 30-day replay; erasure vs logged feature vectors; exactly-once vs latency) and how each is resolved.
20. **Keep the acceptance demo affordable.** `make demo-fast` must finish in under 15 minutes on the measured machine. The full `make demo` must be split into resumable stages of 90 minutes or less.

---

## 3. Environment and verification tiers

Phase 0 probes the environment and writes `docs/environment.md`.

| Tier | Needs | What runs | Used for |
|---|---|---|---|
| **A: native processes** | Java 21, Python 3.12, network to Maven Central, PyPI and release downloads | Kafka in KRaft mode from the Apache tarball, a Flink standalone local cluster, Karapace (schema registry), Valkey, Postgres, ClickHouse (single binary), MLflow, RustFS or the local filesystem, and Kafka Connect with Debezium. All supervised by **process-compose** (a single binary). | Unit, integration, and B3, B4, B5, B7 at a small rate. **Every pipeline must work at Tier A.** |
| **B: Kubernetes (kind, multi-node)** | Docker, kind, kubectl, helm | A kind cluster with 1 control plane and 3 workers. Strimzi (Kafka with 3 brokers in KRaft mode), the Flink Kubernetes Operator (with its autoscaler), Karapace, Valkey, Postgres (CloudNativePG), ClickHouse, MLflow, an Iceberg REST catalog, RustFS (S3 API), Argo CD (GitOps from an in-cluster Gitea mirror of this repo, so no GitHub credentials), KEDA, Chaos Mesh, Prometheus, Grafana, Tempo (traces), Loki (logs) and the OpenTelemetry Collector. | B1, B2, B5 and the full demo. If Docker is missing, CI on GitHub runners runs a reduced Tier B (single-node kind). |
| **C: two regions and cloud** | Docker, enough RAM (see the budget) | Two Kafka clusters (namespaces `region-a` and `region-b`, or two kind clusters if RAM allows) with Strimzi MirrorMaker 2. Terraform for AWS (MSK or EKS + Strimzi, Amazon Managed Service for Apache Flink, ElastiCache for Valkey, S3) is **validated only**. | B6. The Terraform gets `fmt`, `validate`, `tflint`, `checkov` and `trivy config`. |

**One code path.** Configuration selects local or cluster endpoints (`PULSE_PROFILE=local|kind|dr`), never code forks. The Flink jobs are the same jar at every tier.

---

## 4. The business (fictional): Kestrel Health Insurance Ltd

Kestrel is an Indian retail health insurer (INR; Bangalore, Pune, Ghaziabad, Mumbai, Chennai, Hyderabad). It has about **2,000 network hospitals** (synthetic), connected to Kestrel's integration hub through their hospital information systems.

### 4.1 Event sources

| Stream | Producer | Rate model | Deliberate messiness |
|---|---|---|---|
| `preauth.requested` | hospital system: admission, diagnosis (synthetic ICD-10-like code), procedure, room category, estimated cost | seasonal and daily curves; peaks on Monday mornings | duplicates (retry storms), out-of-order delivery, clock skew of ±5 min per hospital |
| `stay.events` | hospital system: room transfers, interim bills, pharmacy dispenses, OT (operating theatre) logs, discharge intent | every few minutes per admitted patient (the high-volume stream) | late batches after a hospital outage (up to 6 h late), bursts |
| `policy.changes` | Debezium CDC from the policy admin Postgres | low | endorsements effective in the past, member additions in mid-term |
| `provider.status` | network team | low | a hospital suspended mid-day (its decisions must change from that event time) |
| `investigation.outcomes` | special investigations unit | **delayed labels**, 30–90 days later | partial labels; some cases never resolved |
| `reviewer.actions` | the human review queue | low | a reviewer approves after the SLA, or two reviewers act on the same case |

**Fraud patterns are planted with ground truth:**
- upcoding (procedure inflated relative to the diagnosis)
- the same member at two hospitals at overlapping times
- phantom admissions (no stay events after pre-auth)
- room-rent inflation
- unbundling
- velocity (many admissions in a short time)
- a **collusion ring**: members, a doctor and a hospital sharing phone numbers or addresses

The base fraud rate is about 2–4%. The generator is **deterministic from a seed and a rate profile**, and writes a ground-truth file for every decision the platform should reach.

### 4.2 Decisioning (synthetic, parameterised)

For each pre-auth request:
- **Hard rules** (eligibility, using policy state *as of the event time* through a temporal join): policy active, waiting periods, sum insured remaining, network status of the hospital, sub-limits.
- **ML fraud score:** gradient-boosted trees (LightGBM) on streaming features.
- **Decision:** `APPROVE` (with an approved amount), `PEND` (sent for human review) or `REJECT` (rule-based only, never by ML alone, as a governance rule). Every decision has a reason code.

**SLA timers.** Cashless authorisation must be decided within **60 minutes** of the request, and discharge authorisation within **180 minutes**. These figures are inspired by the IRDAI health master circular, and you must verify and cite them. Flink timers escalate a pending case at 40 minutes, and auto-approve (with a flag) or escalate to a supervisor at 55 minutes, as a parameter. The internal target for the automated path is p99 under the B1 budget.

### 4.3 Features (computed in Flink, served from Valkey, logged at decision time)

- per member: admissions in the last 30, 90 and 365 days; overlapping stays; days since the policy started
- per hospital: approval rate and average estimated cost per procedure over sliding 1-hour and 24-hour windows; deviation from peer hospitals in the same city (approximate quantiles with t-digest)
- per request: ratio of the estimate to the procedure's city median; whether room category matches the policy cap; count of interim bills so far
- ring features: how many distinct members share a phone or address token with this member in the last 90 days (a streaming join on tokens; tokens are HMACs, so there is no plaintext personal data)

The **feature definitions live in one place** and generate both the Flink (online) code and the point-in-time-correct offline backfill, or are verified equal by B4.

### 4.4 Volume and rate profiles

| Profile | Hospitals | Pre-auths per day | Stay events per day | Purpose | Target run time |
|---|---|---|---|---|---|
| `fast` | 50 | 2k | 100k | tests, `demo-fast` | < 15 min end to end |
| `dev` | 2,000 | 40k | 4M | default demo, B1 at 10× peak | stages ≤ 90 min each |
| `stress` | 2,000 | — | rate ramp until the platform breaks | finding the capacity limit (the "knee") | ≤ 60 min |
| `national` | 20,000 | 400k | 40M | configuration and cost projection only, **not executed** | — |

---

## 5. Target architecture

```mermaid
flowchart LR
  subgraph Producers
    HIS[Hospital systems<br/>pre-auth and stay events]
    PAS[(Policy admin<br/>Postgres)]
    SIU[Investigations<br/>delayed labels]
    REV[Review queue UI]
  end

  subgraph Backbone["Streaming backbone: Kafka (Strimzi, KRaft)"]
    T1[(preauth.requested)]
    T2[(stay.events)]
    T3[(policy.changes CDC)]
    T4[(features.updates)]
    T5[(decisions)]
    DLQ[(dead-letter topics)]
    SR[Schema registry<br/>Avro, BACKWARD_TRANSITIVE]
  end

  subgraph Processing["Stream processing: Flink (operator, autoscaler)"]
    F1[Feature jobs<br/>event time, windows, state]
    F2[Policy temporal join<br/>state as of event time]
    F3[SLA timer job<br/>escalations]
    F4[Iceberg sink job<br/>exactly once]
  end

  subgraph Decide["Decision service (Python, KEDA)"]
    RULES[Hard rules]
    MODEL[LightGBM scorer<br/>model from MLflow]
    EXP[Explanation record]
  end

  subgraph Stores
    VK[(Valkey<br/>online features)]
    PG[(Postgres<br/>decisions, outbox)]
    ICE[(Iceberg on S3<br/>offline store and history)]
    CH[(ClickHouse<br/>real-time analytics)]
    MLF[(MLflow<br/>model registry)]
  end

  subgraph Ops["Operations"]
    OTEL[OpenTelemetry to<br/>Tempo, Loki, Prometheus]
    GRAF[Grafana SLO dashboards]
    CHAOS[Chaos Mesh]
    ARGO[Argo CD GitOps]
  end

  HIS --> T1 & T2
  PAS --> T3
  SIU --> ICE
  REV --> T5
  T1 & T2 & T3 --> F1 & F2
  F1 --> VK & T4
  F2 --> Decide
  T4 --> Decide
  VK --> MODEL
  MLF --> MODEL
  Decide --> T5 & PG
  T5 --> F3 --> T5
  T1 & T2 & T5 --> F4 --> ICE
  T5 --> CH
  ICE --> MLF
  SR -.governs.-> Backbone
  OTEL -.observes.-> Processing & Decide & Backbone
```

### 5.1 Exactly once, end to end

```mermaid
sequenceDiagram
  participant K as Kafka (input topics)
  participant D as Decision service
  participant P as Postgres (decisions + outbox)
  participant O as Kafka (decisions topic)
  participant N as Hospital notifier
  K->>D: poll a batch (read_committed)
  D->>D: rules + features + score
  D->>P: upsert decision keyed by (request_id, decision_version)
  D->>O: produce decision inside a Kafka transaction
  D->>K: commit consumer offsets inside the same transaction
  Note over D,O: a crash before commit means the batch is reprocessed,<br/>and the upsert key and transaction make the retry harmless
  P-->>N: outbox relay delivers with an idempotency key
  N-->>N: receiver dedupes by idempotency key
```

Write the ADR plainly: **"exactly once" here means *effectively once*.** Each hop is idempotent or transactional, and every boundary carries a key. Kafka transactions cover only Kafka-to-Kafka work. The Postgres write and the outbox are made safe by idempotent keys, not by a distributed transaction.

---

## 6. Technology decisions (starting point; each row becomes an ADR)

| Concern | Choice | Why | Rejected (say why in the ADR) |
|---|---|---|---|
| Log | **Apache Kafka (KRaft)**; **Strimzi** on Kubernetes | open-source standard, transactions, MirrorMaker 2 | Redpanda (excellent, but some features need its enterprise licence; check and record), Pulsar |
| Stream processing | **Apache Flink** (Java 21 DataStream + Flink SQL), **Flink Kubernetes Operator** with its autoscaler | the industry standard for stateful, event-time, exactly-once work; savepoints | Spark Structured Streaming (AS OF used Spark; compare honestly: Spark's newer low-latency mode vs Flink's per-record model), Kafka Streams (tied to one library and one JVM), PyFlink (weaker DataStream support; use it only if Java is impossible) |
| Schemas | **Avro** + a Confluent-compatible registry (**Karapace**, or Apicurio in compatibility mode, whichever passes the spike) | compatibility rules enforced by the broker side | JSON without schemas, Protobuf (fine; record why Avro) |
| Online store | **Valkey** | Redis-compatible, BSD licence, sub-millisecond reads | Redis (licence change), Cassandra (overkill) |
| Feature store | **Feast** (Valkey online, Iceberg/Parquet offline) **or** a thin in-house registry if Feast fails the spike | point-in-time joins, a registry | Tecton or Hopsworks (managed or heavy) |
| Decision store | **Postgres** (CloudNativePG) + **transactional outbox** | idempotent upserts, auditable | storing state only in Kafka |
| ML | **LightGBM**, **MLflow** registry (Postgres + S3 backing), SHAP | fast, explainable, governable | deep learning (no need), scoring in Flink with ONNX (record as an alternative; adopt it if the latency budget demands) |
| Lakehouse | **Iceberg** through an **Iceberg REST catalog** (Lakekeeper or Apache Polaris; spike both) on S3 (RustFS) | multi-engine, and REST fixes AS OF's JDBC-catalog lineage and Trino gaps | JDBC catalog (Tier A only), Hive metastore |
| Real-time analytics | **ClickHouse** (Kafka table engine) | fast aggregation on fresh data | Pinot or Druid (stronger upserts, heavier to run) |
| CDC | **Debezium** (Kafka Connect, via Strimzi `KafkaConnect`) | as in AS OF | — |
| Observability | **OpenTelemetry** (trace context carried in Kafka headers) → Tempo, Loki, Prometheus, Grafana; SLO burn-rate alerts | per-hop latency for B1 and B7 | vendor-specific agents |
| Platform | **kind** (multi-node), Helm, **Argo CD** (app-of-apps, from in-cluster Gitea), **KEDA**, **Chaos Mesh**, cert-manager | GitOps and chaos testing are expected at staff level | applying manifests by hand |
| Security | TLS on every Kafka listener, Kafka ACLs per service user (mTLS or SCRAM), tokens for personal data at the producer, OPA for the decision API, External Secrets or sealed-secrets | least privilege on the streams | a single shared superuser |
| Load and chaos | a Python generator (asyncio + confluent-kafka) able to hold the `stress` rate; Chaos Mesh experiments written as code | — | — |
| Python | uv, ruff, mypy, pytest, hypothesis, structlog, typer, FastAPI, confluent-kafka, lightgbm, shap, mlflow, feast, pyiceberg, duckdb (offline checks), matplotlib | — | — |
| Java | Gradle (Kotlin DSL), Flink, Avro, JUnit 5, AssertJ, Testcontainers (only if Docker exists) | — | — |
| CI | GitHub Actions: lint, types and tests (Tier A); a kind smoke test (Tier B on runners); schema compatibility; IaC; docs; security | — | — |

---

## 7. Repository layout

```text
pulse-platform/
  PLAN.md  PROGRESS.md  README.md  Makefile  pyproject.toml  uv.lock  tools.lock.json  process-compose.yaml
  schemas/avro/<topic>/v1.avsc ...          # the contracts, source of truth
  config/
    profiles/{local,kind,dr}.yaml   rates/{fast,dev,stress,national}.yaml
    features/*.yaml (single feature definitions)   rules/*.yaml   slo/*.yaml   policies/*.rego
  src/pulse/                                  # Python
    generator/  decision/  features/ (codegen + offline backfill)  ml/ (train, evaluate, fairness, drift)
    outbox/  review/ (queue API + tiny UI)  replay/  explain/  observability/  cli.py
  flink/                                      # Java 21, Gradle
    jobs/features/  jobs/temporal-policy/  jobs/sla-timers/  jobs/iceberg-sink/  common/ (serde, watermarks, otel)
  tests/{unit,property,integration,contract,chaos,load,acceptance}/
  infra/
    kind/  helm/  argocd/ (app-of-apps)  strimzi/  flink/  chaos/  keda/  observability/
    terraform/aws/{modules,envs/dev}   dr/ (mirrormaker2, failover scripts)
  docs/ README.md  learn/NN-*.md  adr/NNNN-*.md  ASSUMPTIONS.md  STATUS.md  environment.md  versions.md
        runbooks/*.md  glossary.md  _generated/
  .github/workflows/{ci.yml,kind-e2e.yml,schemas.yml,iac.yml,docs.yml,security.yml}
```

---

## 8. Core design rules and the invariants that test them

1. **Event time everywhere.** Every event has `event_time` (set by the producer, possibly skewed), `ingest_time` (when Kafka accepted it) and a `trace_id`. Watermarks are bounded-out-of-orderness per source, with idle-source handling so that a silent hospital doesn't stall the others. Allowed lateness and the side-output policy live in configuration.
2. **Keys and partitions.** Partition by `member_token` for per-member ordering. Hot hospitals are handled with key salting plus a re-aggregation step (ADR). Partition counts are derived from the `stress` results and recorded.
3. **State.** RocksDB state backend, incremental checkpoints to S3, state time-to-live on every keyed state, savepoints before every upgrade. A job's upgrade path is tested: savepoint → new jar → restore.
4. **Idempotency keys** on every external side effect: `(request_id, decision_version)` for decisions, `notification_id` for the outbox, the Iceberg commit tied to the Flink checkpoint.
5. **Logged features.** The exact feature vector, feature versions and model version used for every decision are written to the `decisions` topic and to Iceberg. That makes B4 and B7 possible. Personal data is tokens only. Logged features hold no plaintext personal data, so erasure (crypto-shredding the token mapping, as AS OF does) never needs to rewrite feature logs. Resolve this in the conflicts ADR (rule 19).
6. **Determinism.** Scoring is deterministic: fixed model bytes, fixed thread count, no nondeterministic floating-point paths. Approximate sketches have seeded, documented error bounds.

**Property and contract tests:**
- S1: every `request_id` has exactly one final decision, under any failure in B2
- S2: Flink window results equal the batch recomputation for every key and window (B3)
- S3: for every member, decisions are processed in event-time order
- S4: online features logged at decision time equal the point-in-time offline features (B4)
- S5: replaying any range of any topic creates no duplicate side effects
- S6: every schema change in a pull request is BACKWARD_TRANSITIVE compatible, or CI fails (B5)
- S7: re-scoring a logged feature vector with its logged model version gives a bit-identical score
- S8: after failover, every request in the ground truth has exactly one final decision across both regions (B6)

**Chaos experiments** (Chaos Mesh YAML in `infra/chaos/`, each with a hypothesis, the blast radius, an abort condition and a measured result): broker pod kill, TaskManager kill, decision-pod kill, network delay, network partition between a broker and the controller quorum, filling a broker's disk to its limit, losing the Valkey primary, and a JobManager restart restored from high-availability metadata.

---

## 9. Phases

Each phase ends with: DoD commands pass, ADRs written, notes in `docs/learn/_notes/phase-NN.md`, `PROGRESS.md` updated, commit, push.

### Phase 0: Scaffold, probes, compatibility matrix, budgets (60 min)
- `PROGRESS.md`; the repository layout; Python and Java toolchains; Makefile; pre-commit; CI skeleton.
- Probe CPU, RAM, disk, Docker (start `dockerd` if needed), Java, network, `gh`. Write `docs/environment.md`.
- **Compatibility matrix** (rule 13) and **image existence check** (rule 14) → `docs/versions.md`.
- **Spikes** in `tests/integration/spikes/`, with results in `docs/spikes.md`:
  1. Kafka KRaft tarball: produce and consume with a transaction
  2. a Flink local job reading from Kafka and writing to an Iceberg REST catalog (both candidates), then read back with pyiceberg
  3. the Flink Kubernetes Operator deploying a job on kind
  4. Karapace (or Apicurio) compatibility rules enforced
  5. Feast with Valkey: push then read
  6. Chaos Mesh pod-kill on kind
  7. an Argo CD sync from in-cluster Gitea
- **Micro-benchmarks** (rule 18) → the B1 budget and **resource budget** (rule 16) → `docs/ASSUMPTIONS.md`.
- DoD: `make lint typecheck test` green; every spike passes or has a recorded fallback; both budgets written.

### Phase 1: Requirement conflicts ADR + domain + event generator (60 min)
- ADR 0001, requirement conflicts (rule 19).
- A deterministic generator for every stream in §4.1: rate profiles, clock skew, outages and late bursts, retry storms, planted fraud with ground truth, delayed labels, and a policy admin seed plus changes.
- Two output modes: **produce to Kafka at a target rate** (asyncio; prove it holds the `stress` rate), or **write files** (for offline tests).
- DoD: same seed gives an identical event multiset (test); the generator holds 10× `dev` peak on the measured machine (chart).

### Phase 2: Streaming backbone and stream contracts (50 min)
- Topics with partition counts, retention, compaction (for `policy.changes` and feature snapshots), `min.insync.replicas`, idempotent producers, and dead-letter topics with reason codes.
- Avro schemas for every topic. The registry is set to BACKWARD_TRANSITIVE. A `make schemas-check` CI job compares every changed schema against the registry (B5's gate).
- Kafka ACLs per service user, and TLS (at Tier B).
- DoD: contract tests pass; a breaking schema change fails the CI job (test).

### Phase 3: CDC and the temporal policy join (50 min)
- Debezium from the policy admin system → `policy.changes`. A Flink versioned table plus an **event-time temporal join**: each pre-auth is checked against the policy state **as of its event time**. Link this to AS OF's two clocks in the docs.
- Endorsements effective in the past emit **decision corrections** for affected pending cases (a planted case).
- DoD: the temporal join equals a batch reference for every request (test), and the past-effective endorsement case is handled.

### Phase 4: Flink feature jobs (90 min)
- Every feature in §4.3, generated from or checked against `config/features/*.yaml`: tumbling, sliding and session windows, keyed state with time-to-live, t-digest sketches, the ring-token join, idle-source watermarks, late-data side output, and correction events.
- Sinks: Valkey (online), `features.updates` (for the decision service), Iceberg (history).
- Savepoint and upgrade test. Unit tests with Flink's test harnesses; integration tests on a `MiniCluster`.
- DoD: S2 and B3 green at Tier A; the savepoint → upgrade → restore test is green.

### Phase 5: Decision service, exactly once (75 min)
- Consumes requests plus features, applies hard rules and the ML score, and produces decisions with **Kafka transactions** (`send_offsets_to_transaction`), plus Postgres upserts and a transactional outbox. Every decision writes an explanation record (logged features, versions, rules, SHAP top-k, trace ID).
- Hospital notifier simulator with idempotent receipt.
- DoD: S1, S5 and S7 green at Tier A, including a kill-mid-batch chaos test in-process.

### Phase 6: ML lifecycle and responsible AI (60 min)
- Train on the offline store with **point-in-time-correct** joins (labels arrive 30–90 days later, so be explicit about label leakage). Evaluate with ROC and PR curves, precision at the review queue's capacity, and calibration.
- MLflow registry with stages and an **approval gate**: a model card, a fairness check (false-positive-rate gap across age band, gender and city, with a threshold), and a minimum performance bar.
- Shadow deployment of a challenger: champion vs challenger on live traffic. Drift monitoring (PSI per feature, score drift) and delayed-label performance tracking.
- DoD: training is reproducible (same data and seed give the same model hash); the gate blocks a planted unfair model (test).

### Phase 7: Iceberg history, offline store, replay and backfill (60 min)
- Flink exactly-once Iceberg sink (commits tied to checkpoints), with compaction and snapshot expiry jobs.
- Point-in-time offline feature backfill from Iceberg history. **Kappa-style backfill:** re-run the same feature code over 30 days of history into a new feature version, with no impact on live traffic.
- B4 parity check (S4), and re-scoring from logged features (S7).
- DoD: B4 green at Tier A.

### Phase 8: Human review queue and SLA timers (45 min)
- Flink SLA timer job (escalate at 40 minutes, act at 55; event time vs processing time explained in an ADR). A review API plus a tiny UI page. Concurrency rule: the first reviewer action wins, by optimistic version; the loser gets a conflict.
- DoD: the timer escalation tests (fake clock in the harness) and the two-reviewers race test are green.

### Phase 9: Real-time analytics and the explain API (40 min)
- ClickHouse consuming `decisions` and `stay.events`: turnaround-time SLA, approval and fraud rates, hospital scorecards. Grafana dashboards.
- `pulse explain <request_id>` + API (B7): the full explanation with a trace link.
- DoD: B7 green at Tier A.

### Phase 10: Observability and SLOs (40 min)
- OpenTelemetry across every hop (trace context in Kafka headers, carried through the Flink jobs). Prometheus metrics, consumer lag, Flink backpressure.
- SLOs in `config/slo/*.yaml` with multi-window burn-rate alerts. Runbooks for each alert.
- DoD: a single request's trace shows every hop with its timing (test asserts the span chain).

### Phase 11: Kubernetes platform and GitOps (75 min)
- kind multi-node, plus everything in Tier B through **Argo CD app-of-apps** synced from in-cluster Gitea. Strimzi, Flink Operator (with autoscaler), CloudNativePG, KEDA on decision-service lag, cert-manager, TLS and ACLs, External Secrets or sealed-secrets.
- `make cluster-up` builds everything from zero; `make cluster-down` removes it.
- DoD: `make cluster-up && make e2e-b-smoke` green (a smaller kind smoke test in CI).

### Phase 12: Chaos and schema evolution under load (60 min)
- Chaos Mesh experiments from §8, run under `dev` load, with ground-truth reconciliation (B2) and charts.
- B5 rolling schema upgrade under load.
- DoD: B2 and B5 green at Tier B.

### Phase 13: Performance and capacity (50 min)
- B1 at 10× peak; the `stress` ramp to find the knee; Flink autoscaler and KEDA behaviour charted; partition count and parallelism tuning recorded as ADR updates.
- Cost model for `national` on AWS (MSK or EKS, Managed Flink, ElastiCache, S3), dated pricing, labelled **estimate**.
- DoD: B1 green; capacity chapter numbers are all measured or labelled as projected.

### Phase 14: Two-region failover (60 min, cut-able)
- Two Kafka clusters (namespaces or two kind clusters, by RAM) with MirrorMaker 2 (offset sync, checkpoint connector). The decision service runs active–passive with a region lease. Failover and failback scripts and runbooks. RTO and RPO measured.
- DoD: B6 green at Tier C, or cut with a recorded reason and the design validated.

### Phase 15: Terraform and CI hardening (40 min)
- Terraform AWS modules (validated only); GitHub Actions for Tier A, kind smoke, schemas, IaC, docs and security (gitleaks, pip-audit, trivy, OWASP dependency check for Gradle).
- DoD: `actionlint` clean; IaC validation green.

### Phase 16: Acceptance and demo (45 min)
- `make demo-fast` (< 15 min) runs B3, B4, B5 and B7 at Tier A, plus B1, B2 and B5 reduced if kind exists. `make demo` runs resumable stages of 90 minutes or less, covering all of B1–B7, and writes `docs/_generated/demo/`.
- DoD: `make demo-fast` green from a **fresh clone**; `make demo` stages green.

### Phase 17: Documentation (100 min; protected, never cut)
See §11.

### Phase 18: Final verification and handoff (25 min)
- From a fresh clone: `make lint typecheck test demo-fast docs-check`, with the real output in `docs/VERIFICATION.md`.
- `docs/STATUS.md` (tier per component, known gaps, shortcuts, cuts, next 10 things); final commit and push; pull request if allowed.

---

## 10. Makefile targets (minimum)

`setup lint typecheck test test-property test-contract test-chaos generate local-up local-down cluster-up cluster-down e2e-b-smoke load stress chaos dr-up dr-failover demo demo-fast schemas-check docs-snippets docs-check docs-serve iac-validate clean`

---

## 11. Documentation specification (teaching quality)

**Audience:** a capable data engineer who knows batch and Spark basics but is **new to streaming**: Kafka, Flink, event time, exactly once, feature stores, MLOps, Kubernetes operators, GitOps and chaos engineering. Define every term at first use and link it to `docs/glossary.md`.

### 11.1 Root `README.md`
The promise in one sentence; a hero architecture diagram; B1–B7 with one-line measured results; quickstarts for Tier A (`make local-up demo-fast`) and Tier B (`make cluster-up demo`); a map of the docs; a status table; and a "what's in this repo" tree.

### 11.2 `docs/learn/` chapters
00 Start here · 01 The business: cashless pre-auth, fraud, SLAs · 02 Architecture in one picture, then zoomed in · 03 Events and synthetic data · 04 Kafka from zero (logs, partitions, offsets, replication, KRaft, transactions) · 05 Schemas and stream contracts · 06 CDC and temporal joins (state as of event time; compared with AS OF's two clocks) · 07 Flink from zero (event time, watermarks, windows, state, checkpoints, savepoints) · 08 Exactly once, end to end (and why it is really "effectively once") · 09 Features: online, offline and point-in-time correctness · 10 The decision service: rules, ML and explanation records · 11 The ML lifecycle and responsible AI (labels, leakage, fairness, drift, shadow deployment) · 12 Human review and SLA timers · 13 Streaming lakehouse, replay and backfill (Kappa vs Lambda) · 14 Real-time analytics with ClickHouse · 15 Observability and SLOs · 16 Kubernetes, operators and GitOps · 17 Security on streams · 18 Chaos engineering · 19 Performance and capacity (measured) · 20 Two-region failover · 21 The seven demos, step by step · 22 Decisions recap, batch vs streaming (AS OF vs PULSE: what each guarantees), and interview stories (3 system-design narratives)

### 11.3 Every chapter follows this template
In one sentence · In one picture · The problem (a concrete Kestrel example) · How it works (concepts first, then how it works here, linking to the real files) · See it run (real output) · Why this way (ADRs and rejected alternatives) · What breaks if… (failure modes and how they are detected) · Check yourself (3–5 questions, answers in `<details>`)

### 11.4 Graphics
- At least **3 Mermaid diagrams per chapter, at least 80 in total**. Must-haves:
  - the full architecture and the topic map
  - partitions and consumer groups
  - a watermark timeline with late events
  - window types side by side
  - checkpoint barrier flow
  - the two-phase-commit sink sequence
  - the exactly-once sequence (§5.1)
  - the online/offline feature timeline (point-in-time join)
  - the decision explanation graph
  - the SLA timer state machine
  - the model lifecycle state machine
  - the GitOps flow
  - the chaos experiment lifecycle
  - the MirrorMaker 2 failover sequence
  - the tier map
- At least **12 generated charts** from real runs: B1 latency histogram and per-hop breakdown; throughput vs latency up to the knee; lag through each chaos fault; autoscaling over time; ROC and PR curves; calibration; fairness gaps; PSI drift; feature skew; the failover timeline (RTO and RPO); cost projection.
- `make docs-check` renders every Mermaid block (mermaid-cli), checks every link, and runs `mkdocs build --strict`.

### 11.5 ADRs
MADR format, at least 25, each with context, decision, alternatives, consequences and "what would change this". Every row of §6, plus:
- requirement conflicts (ADR 0001)
- effectively once vs exactly once
- partition key and hot-key salting
- allowed lateness and the correction policy
- event-time vs processing-time timers
- the scoring location (service vs embedded in Flink)
- feature definition as a single source of truth
- the label-delay and leakage policy
- the active–passive regional lease
- the resource budget
- REST catalog choice
- the "no ML-only rejects" governance rule

### 11.6 Style
Short paragraphs, plain words, one idea per paragraph. Label analogies as analogies. Separate "what we built" from "what production would add".

---

## 12. Time budget and cut order

| Phase | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 | 13 | 14 | 15 | 16 | 17 | 18 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Minutes | 60 | 60 | 50 | 50 | 90 | 75 | 60 | 60 | 45 | 40 | 40 | 75 | 60 | 50 | 60 | 40 | 45 | 100 | 25 |

About 18 hours in total. Plan for more than one session: `PROGRESS.md` makes resuming routine. If time or RAM runs short, **cut in this order** and record each cut in `docs/STATUS.md`:
1. the `national` cost detail (keep a one-page estimate)
2. two-region failover (B6) as two kind clusters (keep it as namespaces in one cluster)
3. B6 entirely (keep the validated MirrorMaker 2 design and the runbook)
4. Feast (keep the thin in-house registry)
5. Tempo and Loki (keep Prometheus and Grafana; latency per hop from span logs)
6. the review UI page (keep the API)

**Never cut:** Phases 3, 4, 5, 7, 16, 17, 18; B1–B5 and B7; the property tests; the requirement-conflicts ADR; `docs/STATUS.md` honesty.

---

## 13. Final handoff checklist

- [ ] `make lint typecheck test demo-fast docs-check` green from a fresh clone, with real output in `docs/VERIFICATION.md`
- [ ] B1–B7 green at the tiers stated, outputs in `docs/_generated/demo/` (B6 may be a recorded cut)
- [ ] At least 25 ADRs (ADR 0001 is the requirement conflicts), at least 80 Mermaid diagrams, at least 12 generated charts, 23 chapters following the template
- [ ] `docs/STATUS.md` complete and honest
- [ ] No secrets, no real names, no non-synthetic data (gitleaks clean)
- [ ] Branch pushed; pull request open, or the reason it isn't recorded

---

## Kickoff prompt (the human pastes this into the new session)

```text
Read PLAN.md in full and execute it end to end, autonomously, following its §2 operating rules
for the entire run (rules 13-20 are lessons from a previous build: apply them from Phase 0).
Do not ask me anything: record assumptions in docs/ASSUMPTIONS.md and keep going. Start with
Phase 0. Keep PROGRESS.md current so the work survives any context reset or session change.
When everything in §13 is done or honestly recorded as a gap, finish with a short summary of
what is verified, what is only validated, and what is designed only.
```
