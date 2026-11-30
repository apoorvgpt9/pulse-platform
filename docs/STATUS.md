# Status: what is verified, validated or only designed

> **In one sentence:** this page classifies every component honestly (PLAN.md rule 5) and lists shortcuts and cuts; it is updated at the end of every phase.

**Tiers:** A = native processes (process-compose) · B = kind multi-node · C = two regions / cloud.
**Classes:** **Verified (A/B/C)** = ran and its tests passed at that tier · **Validated only** = written and statically checked, not executed · **Designed only** = a document or config, no running code.

_Last updated: Phase 5 (2026-11-30)._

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
| Model registry in MLflow with approval gate | Designed only | Phase 6 (file-based model store used until then) |
| Feast over the PULSE feature definitions | Designed only | ADR 0012; spike 5 proved Feast with Valkey; views generated in Phase 7 |
| Everything in Phases 3–18 not listed above | not started | — |

## Shortcuts (rule 4)
- **Per-hospital salt counts** (ADR 0021): every hospital is salted with the window's fixed `salt: 4`; a salt count chosen per hospital from its volume is designed only. Upgrade when Phase 13 shows a hot key.
- **City median sketch built per request** (ADR 0001 C6): the t-digest is built from the visible raw values in the window at each request (deterministic, exact parity of insertion order), not maintained as daily digests; memory grows with the window's values (about 4 k per city x procedure at dev scale). Upgrade to settled daily digests at national scale.
- **`hospital_approval_rate_1h` untested end to end**: with the 30 s decision visibility lag, a paced replay at 1,200x (30 s = 10 simulated hours) never has a decision inside the last hour, so the Tier A run logs it as null for every request (unit-tested; exercised at live speed in Phase 13).

## Cuts (PLAN.md §12)
_None yet._
