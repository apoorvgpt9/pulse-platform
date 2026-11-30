# Status: what is verified, validated or only designed

> **In one sentence:** this page classifies every component honestly (PLAN.md rule 5) and lists shortcuts and cuts; it is updated at the end of every phase.

**Tiers:** A = native processes (process-compose) · B = kind multi-node · C = two regions / cloud.
**Classes:** **Verified (A/B/C)** = ran and its tests passed at that tier · **Validated only** = written and statically checked, not executed · **Designed only** = a document or config, no running code.

_Last updated: 2026-11-30, after pull request #1's CI passed (all phases; fresh-clone verification green)._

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
| Deterministic generator (files and Kafka modes, ground truth) | Verified (A) | determinism + property tests; 10x dev peak live run at 98.5% of nominal, on schedule |
| Topics, retention, compaction, DLQ conventions (Tier A) | Verified (A) | `pulse topics apply`; contract tests |
| Avro contracts, registry BACKWARD_TRANSITIVE, CI gate (BACKWARD_ + FULL_TRANSITIVE) | Verified (A) | `make schemas-check` 33/33; B5 fixtures |
| Strimzi Kafka CR (TLS, mTLS, simple authz), KafkaUser ACLs, KafkaTopics | Validated only | rendered from config; schema validation against CRDs in Phase 11 |
| `.github/workflows/schemas.yml` | Verified (GitHub Actions) | its compatibility job passed on pull request #1 (commit 82c9b26) |
| Debezium 3.7.1 CDC from the policy admin Postgres (Tier A Kafka Connect) | Verified (A) | `tests/integration/test_temporal_join.py` (snapshot + streaming) |
| Temporal policy join with corrections (Flink) | Verified (A) | `test_temporal_join.py`: 0/4,487 mismatches vs batch reference; planted backdated endorsements 5/5 corrected (`docs/_generated/phase3/`); unit 8/8 |
| Feature definitions as one YAML, read by Java and Python | Verified (A) | `FeatureDefinitionsTest`, `tests/unit/features`; both engines load `config/features/core.yaml` |
| Request-time point-in-time features (Flink `RequestFeaturesJob`, ingest-time visibility) | Verified (A) | `tests/integration/test_features.py`: 4,487/4,487 vectors equal the offline reference, 21 exact features bit for bit, t-digest median within rank error 0.02 for all (`docs/_generated/phase4/request-features-vs-offline.json`) |
| Materialised window features with allowed lateness, side output, corrections, salting, sessions (Flink `WindowFeaturesJob`) | Verified (A) | B3/S2: bounded run equals batch for all 5 window features (0 missing/extra/wrong); live run: every published window exact (`b3-windows-vs-batch.json`); MiniCluster test, 3 seeds |
| Savepoint -> new jar -> restore (window features) | Verified (A) | `tests/integration/test_features_upgrade.py`: carried-over windows equal batch over all events, new window equals batch after the savepoint (`savepoint-upgrade-restore.json`) |
| Valkey online store writes (`fv:*`, `fw:*`) | Verified (A) | written by both jobs in the Tier A runs; read paths come with the explain API (Phase 9) |
| Hard rules (`config/rules/core.yaml`), equal to the generator's ground truth | Verified (unit) | `tests/unit/decision/test_rules.py`: every request's eligibility equals `expected_rule_outcome`; catalog mirror |
| Bootstrap LightGBM fraud model, deterministic training and scoring, TreeSHAP | Verified (A) | same dataset + seed -> same SHA-256; S7: 2,023/2,023 logged decisions re-score bit for bit (`docs/_generated/phase5/`) |
| Decision service: Kafka transactions + Postgres upsert + outbox (effectively once) | Verified (A) | `tests/integration/test_decisions.py`: S1 2,270/2,270, S5 replay creates nothing, kill -9 after PG commit / after produce / after Kafka commit all exact |
| Outbox relay + hospital notifier simulator (idempotent receipt) | Verified (A) | relay crash after 25 deliveries: 2,295 deliveries, 2,270 stored once |
| MLflow tracking + model registry (Tier A, Postgres backend) | Verified (A) | `tests/integration/test_ml_lifecycle.py`: versions with SHA-256 and gate tags, aliases champion/challenger |
| Governed training with the label-delay policy (ADR 0026), deterministic | Verified (A) | full recomputation gives the same SHA-256 (`docs/_generated/ml/reproducibility.json`); label policy unit-tested |
| Evaluation + approval gate (performance, calibration, fairness at two operating points) + model card | Verified (A) | champion ROC AUC 0.837, lift 6.6 at capacity; planted unfair model blocked (gender FPR gap 0.138) and refused both aliases (`docs/_generated/ml/`) |
| Shadow challenger on live traffic | Verified (A) | 2,024 scored decisions carry both scores; agreement 99.85 % at the PEND threshold |
| Drift (PSI per feature and score) and delayed-label performance tracking | Verified (A) | computed on a 1-day Tier A run and simulated as-of dates (`shadow-drift-delayed-labels.json`) |
| Iceberg history: Flink sink of every topic into `raw.events`, exactly once | Verified (A) | B4 30 days: 5 topics, every committed Kafka record once with its coordinates (62,563 / 102,508 / 61,051 / 61,051 / 61,051 rows) |
| Kappa backfill: the live feature code over Iceberg into a new feature table | Verified (A) | B4: 61,051 backfilled vectors = logged vectors, 0 differences (212 s for 30 days) |
| Offline point-in-time reference over the lake = logged vectors (S4) | Verified (A) | **B4 PASS** (2026-11-30 10:47, `docs/_generated/b4/b4-online-offline.json`): 61,051 vectors, 21 exact features 0 skew, sketch and derived within tolerance, 0 late visibility exceptions |
| Re-scoring from logged vectors (S7) at 30 days | Verified (A) | B4: 54,687 / 54,687 bit-identical |
| Training on the Iceberg offline store + shadow comparison | Verified (A) | B4: challenger gate PASS (ROC AUC 0.835), agreement with the champion 99.86 % at the PEND threshold |
| Iceberg maintenance (compaction, snapshot expiry) | Verified (A) | `tests/integration/test_iceberg_maintenance.py` on the B4 lake: 24 data files compacted to 8, 3 snapshots expired to 1, 348,224 rows intact |
| Feast over the PULSE feature definitions | Designed only | ADR 0012; spike 5 proved Feast with Valkey; the thin registry is used instead (cut candidate 4) |
| SLA timers (Flink, processing time on recorded deadlines) | Verified (A) | `SlaFunctionTest` 7/7 (fake clock); `tests/integration/test_review_sla.py`: 109 auto-approved, 5 to supervisor, 0 early, 25/25 lost to reviewers |
| Review API + page, first action wins (optimistic version), reviewer.actions relay | Verified (A) | race 40/40: one 200 + one 409 each, one final decision by the winner; late reviewer 409 names the timer (`docs/_generated/phase8/review-sla.json`) |
| ClickHouse analytics: Kafka engine (AvroConfluent via the registry) -> ReplacingMergeTree; turnaround, rates, scorecards | Verified (A) | `tests/acceptance/test_b7_explain.py::test_analytics...`: ClickHouse decisions = Postgres (4,680), stay events = Kafka (6,705), 0 decode errors; charts `analytics-*.png` |
| Explain API and `pulse explain` (B7) | Verified (A) | **B7 PASS**: 30 random decisions from "yesterday": input offsets checked against Kafka, vectors with versions, rules, model hash, SHAP, review case and winning action, 4 hops, trace link; 26/26 re-scored bit for bit (`docs/_generated/b7/`) |
| Tracing: W3C context in Kafka headers, one span per hop (OTel, Tempo) | Verified (A) | `tests/integration/test_tracing.py`: 12/12 sampled traces show hospital.submit -> temporal-join -> request-features -> decide with correct parents (`docs/_generated/phase10/trace-span-chain.json`) |
| Prometheus metrics, consumer lag exporter, SLO rules (burn rates), runbooks, Grafana dashboard | Validated only | `make slo-check`: 50 rules pass `promtool`; metrics endpoints implemented; Prometheus/Grafana not yet run against live traffic |
| B5: schema evolution with no downtime (Tier A) | Verified (A) | `tests/acceptance/test_b5_schema_evolution.py` PASS: v1 -> v2 mid-stream (917 + 1,340 requests, all decided), 0 Flink restarts, decision service not restarted, DLQs 0; v3 refused by the registry (409) and the CI gate (exit 1); registry restored |
| B1: fast decisions under load (10x dev peak, Tier A) | Verified (A) | `tests/acceptance/test_b1_load.py` PASS: 7,123 requests at 1,162 msg/s, p99 174 ms (budget 1,000), per-hop breakdown from 300 traces (`docs/_generated/b1/`) |
| Tier B platform: kind (4 nodes), Argo CD app-of-apps from in-cluster Gitea, 12 Applications Synced/Healthy | Verified (B) | brought up 2026-11-30 (operators, Strimzi Kafka, CNPG, Apicurio, Lakekeeper + RustFS, Valkey, Kafka Connect + Debezium, Flink session cluster + 4 session jobs, services, KEDA, cert-manager, Chaos Mesh); bring-up fixes in commits 58d4b33, 9685f92 |
| `make cluster-up` from zero in one uninterrupted run with the final manifests | Verified (B) | **PASS** on 2026-11-30 (commit 9b7dddb): `make cluster-down && make cluster-up && make e2e-b-smoke` ran 13:50:52-14:01:42 UTC with no manual step; images built, 12 Applications Synced/Healthy after 461 s, smoke 469/469 decided once (`docs/_generated/kind/cluster-up-from-zero.txt`). The earlier attempt 1 found two start-order bugs, fixed before this run (baf4b90, d2cad51) |
| Strimzi Kafka (TLS, mTLS KafkaUsers per service with ACLs from `config/acls.yaml`, KafkaTopics) | Verified (B) | every principal used by its pod; the test-only `harness` principal through the TLS node-port listener |
| Tier B end-to-end smoke (`make e2e-b-smoke`) | Verified (B) | PASS: 469/469 requests decided once, in Postgres and on the topic (`docs/_generated/kind/e2e-smoke.json`) |
| **B2: exactly once under chaos** | Verified (B) | **PASS** (`docs/_generated/b2/b2-chaos.json`, chart `b2-lag-through-faults.png`): 2,279 ground-truth requests, 0 lost, 0 duplicated, 2,279 in Postgres; Iceberg 4,516 rows = the topic's records with the same coordinates; 2,279/2,279 notifications stored once; every fault recovered within 120 s (broker kill 17.7 s, TaskManager kill 109.4 s, decision pod 19.4 s, partition 39.5 s). **Network delay replaced by a partition** (see Gaps); the recovery threshold (100 records for 6 s) and the 120 s objective were fixed while analysing this run, not before it |
| **B5 at Tier B** | Verified (B) | **PASS** (`docs/_generated/b5/b5-schema-evolution-kind.json`): 2,304 requests (937 v1, 1,367 v2) all decided, no Flink restarts, same decision pods, no DLQ growth, v3 refused (409) and the CI gate fails. Autoscaling frozen for the rollout window: in run 1 the Flink autoscaler rescaled a consumer mid-rollout (kept as `...-run1-autoscaler-rescale.json`) |
| Flink Kubernetes Operator autoscaler | Verified (B) | rescaled `request-features` twice under load (2 -> 4 and 2 -> 6 vertex parallelism; `docs/_generated/kind/flink-autoscaler-events.json`) |
| KEDA ScaledObject on decision-service lag | Verified (B) | `tests/kind/test_keda_autoscaling.py` PASS (`docs/_generated/kind/keda-autoscaling.json`, chart `autoscaling-keda.png`): a 13,267-record backlog built while paused at 0; on resume KEDA restored 2 replicas in 7 s and the HPA scaled to 4 within 22 s; drained in 85 s (~210 decisions/s); scaled in to 2 about 5 min later (HPA stabilisation); 13,267 decided once. Found on the way: Argo CD reverted every scaling action until `replicas` left the manifest (`ignoreDifferences`) |
| Chaos Mesh: pod kill (broker, TaskManager, decision pod), iptables partition | Verified (B) | B2 |
| MirrorMaker 2, region B Kafka, regional lease (B6 design) | Validated only | `kubectl apply --dry-run=server` against Strimzi 1.3.1 CRDs (`docs/_generated/dr/validate.txt`); ADR 0027; runbook |
| Terraform AWS modules (network, EKS, MSK + IAM from `config/acls.yaml`, Aurora, ElastiCache, S3 lake, ECR) | Validated only | `make iac-validate`: fmt, `terraform validate` (AWS provider 6.74.0), TFLint 0.66.0, Trivy 0.76.2 at MEDIUM+ all clean; never applied |
| GitHub Actions: ci, schemas, iac, security, kind-smoke, docs | Verified (GitHub Actions) | all 12 jobs passed on pull request #1 (commit 82c9b26, 2026-11-30), including the kind smoke test (Tier B from zero on a 4-core, 16 GB runner, 19 min) and OWASP Dependency-Check's CVSS ≥ 9 gate with one accepted risk, suppressed until 2027-02-28 (see Gaps); actionlint clean; pip-audit: no known vulnerabilities |
| Cost of `national` on AWS | **Estimate** | `tools/cost_model.py`: about 2,533 USD a month at on-demand list prices, ap-south-1, AWS price lists of 2026-09-11 to 2026-11-29 (`docs/_generated/cost/`) |
| Stress ramp to the knee (Tier A) | Verified (A) | `make stress` (2026-11-30 14:04-14:22): six 90 s steps, 10x to 80x the dev peak; p99 184 / 243 / 434 / 705 ms up to 40x (4,686 msg/s), then 1,236 ms at 60x and 4,101 ms at 80x: **knee at 60x (latency budget)**; input kept up at every step; 25,777 / 25,777 requests decided (`docs/_generated/stress/stress-knee.json`, chart `stress-throughput-vs-latency.png`) |
| `make demo-fast` (Phase 16) | Verified (A) | from a fresh clone (commit 95e4f48): B3, B4 (2 days), B5, B7 all PASS in **13.7 min** (< 15), `docs/VERIFICATION.md`; stage evidence in `docs/_generated/demo/` |
| Fresh-clone verification (`make lint typecheck test demo-fast docs-check`, PLAN.md §13) | Verified (A) | run 3 green end to end (`docs/VERIFICATION.md`); runs 1 and 2 found two Tier A bootstrap bugs (Postgres roles, the registry's compatibility rule), both fixed |
| `make demo` (all stages, resumable) | Validated only | the same stages and the same tests; each stage also ran on its own (B1, B2, B4 30 days, B5 Tier B) but `make demo` has not run as one session |
| Documentation (Phase 17) | Verified (docs-check) | `make docs-check` green in the fresh clone: 81 Mermaid diagrams render in Chromium, 23 chapters, 30 ADRs, 17 charts, every relative link resolves; `mkdocs build --strict` passes |

## Shortcuts (rule 4)
- **Per-hospital salt counts** (ADR 0021): every hospital is salted with the window's fixed `salt: 4`; a salt count chosen per hospital from its volume is designed only. Upgrade when Phase 13 shows a hot key.
- **City median sketch built per request** (ADR 0001 C6): the t-digest is built from the visible raw values in the window at each request (deterministic, exact parity of insertion order), not maintained as daily digests; memory grows with the window's values (about 4 k per city x procedure at dev scale). Upgrade to settled daily digests at national scale.
- **`hospital_approval_rate_1h` untested end to end**: with the 30 s decision visibility lag, a paced replay at 1,200x (30 s = 10 simulated hours) never has a decision inside the last hour, so the Tier A run logs it as null for every request (unit-tested; exercised at live speed in Phase 13).

- **Offline reference pruning** (found by B4 at 30 days): the Python reference pruned by visibility time, assuming
  ingest >= event time - 5 min; a compressed replay with simulated dates past the wall clock breaks that, and it
  reported 810 + 604 false skews. Now it prunes in event time (property test against brute force). The online job
  and the backfill were right all along (0 backfill differences).

- **JobManager metaspace grows with every job submission** (known issue, Phase 9): the REST jar-run executes each
  job's `main()` inside the JobManager, and some class loaders are not released; at 512 MiB it failed after about
  60 submissions in one session (exit 239, restarted by process-compose). Mitigation: 1 GiB metaspace and a
  JobManager restart between long demo stages. Root cause (which class keeps the loader) not yet found.

## Gaps (found, not fixed, recorded)
- **No network delay or loss can be injected on this machine.** The kernel has no `netem` qdisc (`CONFIG_NET_SCH_NETEM` is not set) and no `prio` qdisc, so every tc-based Chaos Mesh action (delay, loss, bandwidth) fails with "unable to set tcs". B2's "2 s network delay into one broker" was replaced by a partition of that broker from every pod (iptables on the peers' side): unbounded delay, a harsher fault. Chaos Mesh then never ends the experiment on its duration (the selected pod's record keeps retrying); the test pauses it itself. On a normal kernel the delay experiment runs as written.
- **Other PLAN.md §8 chaos experiments not run:** filling a broker's disk (unsafe here: kind's local-path volumes have no size limit, so it would fill the host disk), losing the Valkey primary (Tier B Valkey has one instance), a JobManager restart from HA metadata. Each has its hypothesis in chapter 18; not executed.
- **Sealed Secrets / External Secrets not used** (ADR 0020): Tier B generates its secrets in-cluster (`tools/kind/secrets.sh`); Tier C designs AWS Secrets Manager through External Secrets (the IAM role is in the Terraform).
- **Tier B host access through `kubectl port-forward` is fragile:** kubectl exits on any reset connection; `tools/kind/pf-loop.sh` restarts it, and host Postgres connections disable TLS on the tunnel (which is itself TLS), because Postgres resets the TCP connection after a TLS close.
- **A pending Flink transaction after a TaskManager kill blocks read_committed consumers** until it is aborted (B2: decision-service lag climbed for ~45 s after the TaskManager came back). Correctness held; recovery time is the cost. Tuning `transaction.timeout.ms` is the lever.
- **Two Jetty 9.4 vulnerabilities (CVSS 9.1) inside `hadoop-client-runtime` 3.4.3, above OWASP Dependency-Check's CVSS ≥ 9 gate, accepted until 2027-02-28:** CVE-2026-2332 (request smuggling in the HTTP/1.1 parser, fixed in Jetty 9.4.60) and CVE-2026-10050 (Digest authentication password encoding, fixed in 9.4.63), in the Jetty copy Hadoop shades. No Hadoop release ships a fixed Jetty: 3.5.0, the newest, has 9.4.58, the last 9.4 release on Maven Central. PULSE only builds a Hadoop `Configuration` for Iceberg's REST catalog in the Flink jobs and runs no Hadoop HTTP server. **Accepted by the owner for 90 days (2026-11-30):** suppressed until 2027-02-28 in `.github/dependency-check-suppressions.xml`, for these two CVEs in that jar's Jetty entries only; on that date the gate fails again and the risk is decided anew (upgrade Hadoop if a release with Jetty 9.4.63 or later exists). (The same two CVEs also came in through `avro-tools`, the Avro code generator; it was replaced by `avro-compiler`, which has no Jetty.)

## Cuts (PLAN.md §12)
- **Cut 3 (B6 entirely), therefore also cut 2.** Two Kafka clusters plus MirrorMaker 2 need about 2 GiB more than Tier B's budget (ADR 0006) on this 16 GB machine, which already runs Tier B at about 11.4 GiB. Kept, as the cut asks: the validated MirrorMaker 2 design (`infra/dr`, server-side validated), ADR 0027 and the runbook. `make dr-up` and `make dr-failover` say so and exit 2.
- **Cut 4 (Feast).** The thin in-house registry over `config/features` is used; Feast with Valkey was proven in spike 5 only.
- **Cut 5, in part (Loki).** Tempo, Prometheus and Grafana are kept; Loki was never deployed: logs are structured JSON in process-compose's files (Tier A) and pod logs (Tier B).
- **Cut 1 (national cost detail): applied as written.** The cost model is the one-page estimate the cut keeps, with real dated list prices rather than a detailed model.
- Not cut: the review UI page (cut 6), B1–B5 and B7, the property tests, the conflicts ADR.

## Handoff
- Branch `claude/determined-hamilton-d0xfoe` is pushed; pull request [apoorvgpt9/pulse-platform#1](https://github.com/apoorvgpt9/pulse-platform/pull/1) is open against `main` (opened at the owner's request).
- Next ten things: run `make demo` as one session; run B6 on a machine with about 2 GiB more memory (or at Tier C); run the network-delay, disk-fill, Valkey-loss and JobManager-HA chaos experiments where the kernel and volumes allow; tune `transaction.timeout.ms` for faster recovery after a TaskManager kill; Sealed Secrets or External Secrets at Tier B; Feast over the feature definitions; Loki for logs; per-hospital salt counts; settled daily t-digests for national scale; application-mode Flink deployments with one identity per job.
