# Status: what is verified, validated or only designed

> **In one sentence:** this page classifies every component honestly (PLAN.md rule 5) and lists shortcuts and cuts; it is updated at the end of every phase.

**Tiers:** A = native processes (process-compose) · B = kind multi-node · C = two regions / cloud.
**Classes:** **Verified (A/B/C)** = ran and its tests passed at that tier · **Validated only** = written and statically checked, not executed · **Designed only** = a document or config, no running code.

_Last updated: Phase 10 (2026-11-30)._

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
| `.github/workflows/schemas.yml` | Validated only | actionlint clean; not run on GitHub yet |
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
| Stress ramp to the knee; autoscaler and KEDA behaviour charts | not started | Phase 13 (Tier B for the autoscalers) |
| Everything in Phases 11–18 not listed above | not started | — |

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

## Cuts (PLAN.md §12)
_None yet._
