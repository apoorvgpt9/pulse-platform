# Assumptions

> **In one sentence:** every choice PLAN.md left open is recorded here with why it was made and how to change it (PLAN.md rule 1); the two budgets PLAN.md requires before building (rules 16 and 18) are at the top.

Format: **A-NN. Assumption.** *Why.* *How to change it.*

## 1. The B1 performance budget (rule 18)

B1 says: replay a realistic day at 10× its peak rate; the p99 latency from a pre-auth request event to a decision event must stay within budget. The plan's target is "p99 < 1 s for the automated path at 10× peak on a 4-core, 16 GB machine". Before building anything, Phase 0 measured the parts (see [spikes.md](spikes.md#micro-benchmarks-rule-18)) to check that target is feasible.

**What "10× peak" means, in numbers.** The `dev` profile has 40,000 pre-auths and 4,000,000 stay events per day. Its daily curve ([`config/rates/dev.yaml`](../config/rates/dev.yaml)) puts the busiest hour (Monday mid-morning) at **2.537× the average hour** (computed by `pulse generate rates`, output in [`_generated/generator/rates-dev.json`](_generated/generator/rates-dev.json); the Phase 0 estimate was 2.5). So:

| | Daily average | Peak (2.537×) | **10× peak (B1)** |
|---|---|---|---|
| `preauth.requested` | 0.463 /s | 1.175 /s | **11.75 /s** |
| `stay.events` | 46.3 /s | 117.5 /s | **1,174.6 /s** |

B1 generates this as `pulse generate kafka --profile dev --intensity 10 --flat-peak`: every hour held at the peak hour's rate, ten times over, with event times on the wall clock (not a compressed timeline). That is about 1,190 input events per second, roughly 0.4% of the measured Python producer rate and well inside what one Flink TaskManager handled in the latency probe.

**The path and its budget.** "Automated path" = a request that is decided by rules and the model without a human. Latency is measured from the request's `ingest_time` (when Kafka accepted it) to the moment the decision is readable by a `read_committed` consumer of `decisions`.

| Hop | Design (built in Phases 3–5) | Measured basis | Budget (p99) |
|---|---|---|---|
| 1. `preauth.requested` → temporal policy join → `preauth.validated` | Flink, **at-least-once** sink + idempotent downstream | Flink at-least-once hop p99 17.5 ms | 50 ms |
| 2. `preauth.validated` → feature job → `preauth.enriched` | Flink, at-least-once; waits for the ingest-time watermark so features are point-in-time correct (ADR 0001) | Flink hop 17.5 ms + watermark bound (250 ms) + emit interval (50 ms) | 400 ms |
| 3. `preauth.enriched` → decision service → `decisions` | Python: rules + LightGBM + SHAP + Postgres upsert + Kafka transaction commit | Kafka hop p99 12.6 ms; scoring and commit measured in Phase 5 | 250 ms |
| **Total** | | | **≤ 700 ms design target**, **< 1,000 ms acceptance** |

**Why it is feasible, and why not with exactly-once sinks on every hop.** A Flink exactly-once Kafka sink measured p99 1,044 ms with 1 s checkpoints: records become visible only at checkpoint completion. Two such hops in series would blow the budget on their own. So the decision path uses at-least-once Flink sinks with deterministic, idempotent outputs, and the decision service's Kafka transaction provides the exactly-once boundary (ADR 0001, conflict C3).

**B1 acceptance (A-01).** p99 < 1,000 ms for the automated path at 10× `dev` peak, sustained for at least 10 minutes after a 2-minute warm-up, at Tier A; repeated at Tier B and reported either way. *Why:* the plan's target, now backed by measurement. *Change:* `config/slo/decision-latency.yaml`.

**Throughput guard (A-02).** B1 also requires zero consumer lag growth over the 10 minutes (lag at the end ≤ lag at minute 2 + 1 s of traffic). *Why:* latency can look fine while a backlog builds. *Change:* the same SLO file.

## 2. The resource budget (rule 16)

AS OF was killed for running out of memory when two JVMs ran at once on 15 GB. This machine has 15.7 GiB and **no swap**. Measured idle RSS (Phase 0, [`_generated/bench/tier-a-rss-phase0.txt`](_generated/bench/tier-a-rss-phase0.txt)): Kafka 955 MiB, Flink JobManager 587 MiB, TaskManager 1,085 MiB, Postgres 438 MiB, Apicurio 303 MiB, Polaris 319 MiB, RustFS 131 MiB, Lakekeeper 85 MiB, Valkey 13 MiB.

### 2.1 Tier A (native processes): limits

| Process | Request (expected RSS) | Limit (configured cap) | How the cap is enforced |
|---|---|---|---|
| Kafka (broker + controller) | 1.0 GiB | heap 768 MiB, ~1.2 GiB RSS | `KAFKA_HEAP_OPTS` |
| Flink JobManager | 0.6 GiB | 1,792 MiB (raised from 1,024 in Phase 7 and 1,280 in Phase 9: Metaspace now 1 GiB after OutOfMemoryError: Metaspace from repeated job submissions; class loaders leak per REST submission, a known issue) | `jobmanager.memory.process.size`, `jvm-metaspace.size` |
| Flink TaskManager | 2.0 GiB | 3,072 MiB (Metaspace raised to 512 MiB inside it in Phase 7, after a fatal OutOfMemoryError: Metaspace from many job submissions per TaskManager lifetime) | `taskmanager.memory.process.size`, `jvm-metaspace.size` |
| Kafka Connect + Debezium | 0.5 GiB | heap 512 MiB | `KAFKA_HEAP_OPTS` |
| Apicurio Registry | 0.3 GiB | heap 384 MiB | `-Xmx384m` |
| Lakekeeper | 0.1 GiB | 256 MiB | (small by design) |
| RustFS | 0.15 GiB | 512 MiB | (cache-bounded) |
| Postgres | 0.45 GiB | ~700 MiB | `shared_buffers=256MB`, `max_connections=200` |
| Valkey | 0.1 GiB | 512 MiB | `maxmemory 512mb`, `noeviction` |
| ClickHouse | 0.6 GiB | 1,200 MiB | `max_server_memory_usage` |
| MLflow server | 0.3 GiB | 512 MiB | (gunicorn, 2 workers) |
| Decision service (×2) | 0.6 GiB | 2 × 450 MiB | process size checked in tests |
| Outbox relay, notifier, review API | 0.3 GiB | 512 MiB total | |
| Generator | 0.2 GiB | 512 MiB | |
| OTel Collector, Tempo, Prometheus, Grafana (optional at Tier A) | 0.6 GiB | 1.0 GiB | per-binary flags |
| **Total** | **~7.8 GiB** | **~12.3 GiB** | leaves ≥ 3 GiB for the OS and page cache |

**Rule (A-03): never run two heavy workloads at once.** A Gradle build (daemon 1.5 GiB + test JVM 1 GiB) never runs during a load test; Tier A and Tier B never run at the same time; the Polaris candidate stays disabled. `make` targets that start load check `free -m` first and refuse below 3 GiB available.

### 2.2 Tier B (kind): per-stage profiles

Measured in Phase 0 with only the spike workloads: control-plane node 1.68 GiB, each worker 0.84–1.04 GiB (docker stats; cgroup v1 counts page cache). Everything in PLAN.md §3 at once adds up to roughly 18 GiB of limits, which does not fit. So Tier B has a **core** that always runs and **add-ons** that a demo stage switches on through Argo CD values (ADR 0006):

| Group | Components (limit) | Total |
|---|---|---|
| Kubernetes itself | control plane (~1.2 GiB), 3 workers' kubelet/containerd/kindnet/kube-proxy (~0.35 GiB each) | 2.3 GiB |
| Core streaming | Strimzi operator 384 Mi; 3 KRaft dual-role Kafka nodes × 768 Mi (heap 384 Mi); Flink operator 512 Mi; Flink session JobManager 768 Mi + TaskManager 2 Gi; Apicurio 512 Mi; Valkey 256 Mi | 6.7 GiB |
| Core state + services | CloudNativePG operator 256 Mi + Postgres 512 Mi; Lakekeeper 128 Mi; RustFS 256 Mi; decision service 2 × 384 Mi; outbox 128 Mi; notifier 128 Mi; review API 192 Mi | 2.4 GiB |
| Core platform | Argo CD (controller 512 Mi, repo-server 256 Mi, server 256 Mi, cache 64 Mi); Gitea 256 Mi; cert-manager 192 Mi; KEDA 256 Mi; Prometheus 384 Mi; Grafana 192 Mi | 2.3 GiB |
| **Core total** | | **13.7 GiB** → too close to 15.7 GiB; the TaskManager drops to 1.5 Gi and Kafka heaps to 320 Mi under the `lean` profile |
| Add-on `chaos` | Chaos Mesh controller 256 Mi (daemons count in node overhead) | +0.3 GiB |
| Add-on `analytics` | ClickHouse 768 Mi | +0.75 GiB |
| Add-on `ml` | MLflow 384 Mi | +0.4 GiB |
| Add-on `tracing` | OTel Collector 192 Mi, Tempo 256 Mi, Loki 256 Mi | +0.7 GiB |
| Add-on `cdc` | Debezium (Strimzi KafkaConnect) 512 Mi | +0.5 GiB |
| Add-on `dr` | second Kafka cluster (3 × 512 Mi) + MirrorMaker 2 512 Mi | +2.0 GiB, replaces `analytics` + `ml` + `tracing` |

Every pod gets explicit requests and limits from these numbers (enforced by a test over the rendered manifests in Phase 11). The real per-stage peak is measured and written back here in Phase 11.

## 3. Other assumptions

**A-04. Branch and pull request.** Work goes to `claude/determined-hamilton-d0xfoe`, not `build/pulse-v1`. *Why:* the session forces that branch. No pull request is opened. *Why:* the session policy allows one only on the user's explicit request, and PLAN.md defers to that policy. *Change:* ask for a PR, or rename the branch when pushing elsewhere.

**A-05. Schema registry = Apicurio Registry 3.3.6 at both tiers.** *Why:* spike 4: it enforces BACKWARD_TRANSITIVE, follows the Confluent API exactly, and runs natively (Karapace has no reachable native build here and lacks the all-versions compatibility endpoint). *Change:* set `registry.url` in `config/profiles/*.yaml`; the serde code is Confluent-wire-format only.

**A-06. Iceberg REST catalog = Lakekeeper 0.15.1, on RustFS, at both tiers.** *Why:* spike 2, memory, and remote signing. Using S3 at Tier A too (instead of the local filesystem) keeps one code path. *Change:* `catalog` section of the profiles; Polaris settings are kept in `infra/local/polaris/`.

**A-07. Valkey version skew between tiers (7.2 vs 9.2).** *Why:* Valkey binaries are on a blocked host; Ubuntu ships 7.2. PULSE uses only `HSET/HGETALL/HMGET/EXPIRE/pipelines`, identical in both. *Change:* point `tools/local/valkey.sh` at another binary.

**A-08. Docker Hub frugality.** Images are pulled once into host-side pull-through caches. *Why:* 100 anonymous pulls per hour on a shared IP. *Change:* `docker login` raises the limit; the mirrors stay useful.

**A-09. ECR Public is not used.** *Why:* "Data limit exceeded" for this egress IP. *Change:* none needed; every image has a Docker Hub, quay.io or ghcr.io source (see `infra/images.txt`).

**A-10. No real AWS.** Every process gets explicit local S3 credentials and endpoint, and placeholder `AWS_*` variables from the environment are overridden. *Why:* PLAN.md §1.2 (no cloud credentials) and the Polaris incident in spike 2. *Change:* never; Terraform for AWS is validate-only (Phase 15).

**A-11. Local development credentials are committed, real secrets never are.** Tier A uses fixed, obviously-local values (`pulse-local`, `pulse-local-secret`) listed in `config/profiles/local.yaml`. Tier B generates random secrets in the cluster at `make cluster-up` (`tools/kind/secrets.sh`; Sealed Secrets and External Secrets are not used, a recorded gap). Generated passwords (e.g. Gitea's) live in `.data/` (gitignored). *Why:* reproducible local runs without a secrets manager; gitleaks runs in CI. *Change:* `config/profiles/local.yaml`.

**A-12. Timeboxes are guidance for an agent working at machine speed.** The plan's minutes assume an 18-hour run. Where a phase finishes early the next one starts; where one runs long the cut order in PLAN.md §12 applies and the cut is recorded in `docs/STATUS.md`.

**A-13. B2's network fault is a partition.** PLAN.md asks for 2 s of delay into one broker; this machine's kernel has no `netem` (nor `prio`) qdisc, so Chaos Mesh cannot inject delay, loss or bandwidth limits. B2 partitions the broker from every pod instead (unbounded delay). *Why:* the closest fault this kernel allows; harsher, not weaker. *Change:* on a kernel with netem, `infra/chaos/broker-network-delay.yaml` runs as written.

**A-14. B2's stated recovery time.** Recovered = after the fault's lag peak, every decision-path group at or below 100 records for 6 s; objective 120 s per fault. *Why:* 100 records is about 2 s of B2's input, above the Iceberg sink's checkpoint-paced oscillation (up to about 70). These numbers were fixed while analysing the first passing run, not before it (recorded in STATUS). *Change:* `RECOVERED_RECORDS`, `RECOVERY_SLO_S` in `tests/kind/test_b2_chaos.py`.

**A-15. Autoscaling is frozen during a schema rollout (B5 at Tier B).** The Flink autoscaler's rescale is a stop-with-savepoint and resubmit, i.e. a consumer restart unrelated to the schema; the test puts the two consumer jobs' autoscalers in advisor mode for the window and restores them. *Why:* B5's claim is "no restart caused by the schema change"; a planned operation should not run concurrently. *Change:* `_freeze_autoscaling` in `tests/kind/test_b5_schema_evolution_kind.py`.

**A-16. Host access to Tier B Postgres disables TLS on the kubectl tunnel.** Postgres resets the TCP connection when a TLS session closes, and `kubectl port-forward` exits on any reset (10 of 20 TLS connections failed; 20 of 20 plain ones succeeded). The tunnel itself is TLS (kubectl to API server to kubelet); in-cluster clients keep TLS. *Change:* `tools/kind/host-access.sh`.

**A-17. The national cost estimate.** On-demand list prices from AWS's public price list for ap-south-1 (publication dates recorded), one region, no Savings Plans, no support, no DR region; volumes per message from Tier A measurements; every assumption in `VOLUME` in `tools/cost_model.py`. *Why:* cut 1 keeps a one-page estimate. *Change:* `tools/cost_model.py --refresh`.

**A-18. `make demo-fast` runs reduced settings.** B4 for 2 days instead of 30 (B7 is fixed at 2 days; the first fresh-clone run with 3 days took 16.4 minutes, including the model training that now happens in `make setup`); a stage's evidence goes to `docs/_generated/demo/<stage>/`; the canonical evidence the documentation quotes comes from the full runs and is never overwritten by a demo run. *Why:* the 15-minute budget. *Change:* `FAST` in `tools/demo.py`.

**A-19. The KEDA experiment builds its backlog by pausing autoscaling at 0 replicas.** *Why:* B2's load is too light to exceed the lag target (200 records per replica); a deterministic backlog shows the whole scale-out and scale-in. *Change:* `tests/kind/test_keda_autoscaling.py`.

**A-20. Kafka Connect gets 768 MiB at Tier B** (ADR 0006's budget said 512 MiB): it was OOM-killed at 512 MiB while Debezium streamed a 147k-row policy seed. *Change:* `infra/gitops/platform/connect/connect.yaml`.
