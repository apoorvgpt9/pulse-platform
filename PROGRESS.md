# PULSE build progress (durable memory)

> After any context reset: read this file and `git log --oneline | head -30` before anything else.
> Rules live in PLAN.md §2. Status classification lives in docs/STATUS.md.

## Current phase

**Phases 7 (finishing), 8 (testing), 9 (code drafted)** (Phases 0-6 done 2026-11-30)

## Next action

1. Phase 7: B4 at 30 days ran (2026-11-30 09:45-10:12): lake exactly once (5 topics), backfill = logged
   61,051/61,051, S7 54,686/54,686, 0 late visibility exceptions, challenger gate PASS; ONLY failure: the Python
   offline reference showed 810+604 skews. Root cause = the reference's pruning compared event time with
   ingest time (invalid when simulated dates run past the wall clock). Fixed in src/pulse/features/offline.py
   (event-time index) + tests/unit/features/test_offline_reference.py (property test vs brute force).
   Re-check of the recorded run: scratchpad b4/recheck.py -> .data/logs/b4-recheck.log. Then re-run the full
   B4 test (27 min, nothing else CPU-heavy alongside) to regenerate docs/_generated/b4/b4-online-offline.json.
2. Phase 8: sla-timers JUnit 7/7 green; Tier A test tests/integration/test_review_sla.py (log
   .data/logs/test-review-sla.log) -> docs/_generated/phase8/review-sla.json. ADR 0023 written (IRDAI
   circular verified: IRDAI/HLT/CIR/PRO/84/5/2024 para 15(b) 1 h, 16(a) 3 h).
3. Phase 9: ClickHouse config (infra/local/clickhouse, tools/local/clickhouse.sh, process-compose entry
   `clickhouse`, disabled by default), DDL src/pulse/analytics/clickhouse.sql, queries store.py, charts.py,
   explain module src/pulse/explain/, `pulse explain`, GET /api/explain/{id}; B7 test
   tests/acceptance/test_b7_explain.py (needs `process-compose project update -f process-compose.yaml` then
   `process-compose process start clickhouse`). ADR 0016 written.
4. Commit + push after each phase's evidence exists (Phase 7 commit pending).

## How to resume Tier A after a reset

1. `nohup dockerd > .data/logs/dockerd.log 2>&1 &` only if Docker is needed (Tier B / spikes 3,6,7).
2. `make setup` (idempotent), then `make local-up` (process-compose, detached). `polaris` is disabled
   by default (spike candidate only).
3. Kind: `make cluster-up` (starts registry mirrors first). The Phase 0 spike cluster was deleted to save
   memory; mirror caches persist in docker volumes `pulse-mirror-*`.

## Branch / PR policy

- PLAN.md rule 3 asks for branch `build/pulse-v1`. The session forces branch
  `claude/determined-hamilton-d0xfoe` and forbids pushing elsewhere, so all work goes there.
- Pull request: the session policy says "do not create a pull request unless the user explicitly
  asks for one". The kickoff prompt did not explicitly ask for one, and PLAN.md defers to the
  session policy ("open a pull request only if the session's policy allows it"). So no PR is
  opened; the branch is pushed after every phase.

## Phase checklist

| Phase | Title | Status | Verified by |
|---|---|---|---|
| 0 | Scaffold, probes, compatibility matrix, budgets | **done** | `make lint typecheck test`; `make spikes` (7/7 pass) |
| 1 | Requirement conflicts ADR + domain + generator | **done** | determinism + property tests; `pulse generate kafka --profile dev --intensity 10 --flat-peak` 1,168 msg/s (98.5% nominal), chart |
| 2 | Streaming backbone and stream contracts | **done** | `make test` (contract 38), `make schemas-check` 33/33, B5 v3 fixture fails the gate |
| 3 | CDC and the temporal policy join | **done** | `pytest tests/integration/test_temporal_join.py` 0/4,487 mismatches; planted corrections 5/5; unit 8/8 |
| 4 | Flink feature jobs | **done** | `pytest tests/integration/test_features.py` (B3/S2 PASS, 4,487/4,487 vectors = offline), `test_features_upgrade.py` PASS; JUnit 22 incl. MiniCluster x3 |
| 5 | Decision service, exactly once | **done** | `pytest tests/integration/test_decisions.py` 4/4 (S1, S5, S7, notifications, kill -9 at 3 points); unit rules = ground truth |
| 6 | ML lifecycle and responsible AI | **done** | `pytest tests/integration/test_ml_lifecycle.py` 3/3 (same SHA-256 twice; planted unfair blocked; shadow/drift/delayed labels); unit 9 |
| 7 | Iceberg history, offline store, replay, backfill | in progress | B4 30 d: all but the offline reference (fixed; re-run pending) |
| 8 | Human review queue and SLA timers | in progress | JUnit 7/7; Tier A test running |
| 9 | Real-time analytics and the explain API | code drafted | |
| 10 | Observability and SLOs | pending | |
| 11 | Kubernetes platform and GitOps | pending | |
| 12 | Chaos and schema evolution under load | pending | |
| 13 | Performance and capacity | pending | |
| 14 | Two-region failover | pending | |
| 15 | Terraform and CI hardening | pending | |
| 16 | Acceptance and demo | pending | |
| 17 | Documentation | pending | |
| 18 | Final verification and handoff | pending | |

## Environment facts (probed 2026-11-30)

- 4 vCPU (Intel Xeon @ 2.10GHz, KVM), 15.7 GiB RAM, **no swap**, ~60 GB free disk.
- Ubuntu 24.04.5, kernel 6.18, cgroup **v1** (matters for kind / kubelet).
- Docker 29.9.3 installed; daemon NOT running at start. Started with
  `nohup dockerd > <scratch>/logs/dockerd.log 2>&1 &` (rule 17). `docker pull` works via the proxy.
- Containers cannot reach the host's egress proxy (127.0.0.1:36511) → kind nodes cannot pull
  images themselves; pre-pull on the host and `kind load` (or a local registry).
- Java: OpenJDK 21.0.13. Python: 3.13 default, **3.12 at /usr/bin/python3.12**; uv present.
- Node 22, Go present. gh present (proxy-injected token). No kind/kubectl/helm preinstalled.
- Maven: repo1.maven.org flaky (404s) -> Gradle uses Google's mirror first. GitHub API/release pages
  blocked, release assets OK. Docker Hub: 100 pulls/h shared. ECR Public: data limit exceeded.
- kind needs `failCgroupV1: false` + containerd `restrict_oom_score_adj = true` (CAP_SYS_RESOURCE dropped).
- Port 9000 = RustFS; Apicurio mgmt -> 8781, Lakekeeper metrics -> 9180, Flink REST 8090.
- Outbound HTTPS via proxy; Maven Central, PyPI, Apache downloads/archive, GitHub API, Docker Hub,
  quay.io, ghcr.io, registry.k8s.io, dl.k8s.io, HashiCorp releases reachable.
  `download.valkey.io` and `builds.clickhouse.com` return 403 (policy).

## Verified (with command)

- Phase 0: `make lint typecheck test` green (ruff, Spotless, actionlint, gitleaks; mypy --strict; javac+ErrorProne; pytest 9; JUnit).
- Spikes 1-7 pass: `.venv/bin/pytest tests/integration/spikes` (results in docs/_generated/spikes/*.json).
- Micro-benchmarks: `tests/load/micro_bench.py {kafka-throughput,kafka-latency,flink-latency}` -> docs/_generated/bench/.
- Images: `tools/check_images.sh` -> 34/34 OK.
- Phase 1: `pytest tests/unit/generator tests/property` (determinism, invariants, bitemporal restatement);
  10x dev peak live run -> docs/_generated/generator/kafka-dev-10x-peak.json (+ chart); max rate 17,189 msg/s
  (kafka-dev-max-rate.json, single process).
- Phase 2: `make schemas-check` 33/33; `pytest tests/contract` 38 (incl. registry evolution tests);
  `pulse schemas register` -> 11 subjects, global BACKWARD_TRANSITIVE.

- Phase 3: `pytest tests/integration/test_temporal_join.py` 0/4,487 mismatches, planted corrections 5/5.
- Phase 4: `pytest tests/integration/test_features.py` (B3 bounded run exact for all 5 window features, live
  published windows exact, request vectors = offline PIT reference, 0 late visibility exceptions);
  `pytest tests/integration/test_features_upgrade.py` (savepoint -> new jar -> restore exact);
  `cd flink && ./gradlew :jobs:features:test` 22/22; `make lint typecheck test` green.

- Phase 5: `pytest tests/integration/test_decisions.py` (S1 2,270/2,270; S5 replay: 0 new; S7 2,023/2,023
  bit-identical; notifications 2,270 stored / 2,295 delivered; kill after_pg_commit/after_produce/
  after_kafka_commit exact); `pytest tests/unit/decision`. Champion pulse-fraud v1 sha256 785ab824...
  (.data/models; `pulse ml bootstrap` regenerates the same bytes).

- Phase 6: `pytest tests/integration/test_ml_lifecycle.py` 3/3; MLflow champion pulse-fraud v1 (sha256
  56c8e79c...), unfair v2 (gate failed), challenger v3. Training dataset cached in .data/training
  (fast-110d-20263130-governed, 7 min to generate). `pytest tests/unit/ml` 9.

## Blockers

(none)

## Key decisions so far

Apicurio (ADR 0002), Lakekeeper on RustFS (0003), version matrix (0004), mirrors + kind patches (0005),
resource budget + Tier B profiles (0006). B1 budget: p99 < 1000 ms, design 700 ms (ASSUMPTIONS.md §1).
Planned ADR numbering 0007-0030 is listed in docs/adr/README.md. Written so far: 0001-0007, 0010,
0021, 0030. Generator memory at 10x dev peak: 1.95 GB RSS (census ~1.06 M patients), warm-up ~250 s.
Phase 4: per-topic visibility lags (validated/stay 1 s, decisions 30 s; ADR 0029); sessions fire once in
Flink, corrector merges additively (ADR 0022); router persists the watermark (restore); idleness only live.
Flink finding: drain does not fire windows of an idle source (RecordWriterOutput drops watermarks while idle).
hospital_city added to preauth.requested/validated v1 (pre-release contract change, registry re-registered).
Apicurio: legacy id mode OFF (content ids, Confluent semantics); registry + topics were reset once after
fixing that (2026-11-30 06:2x).

## Long-running jobs

- 2026-11-30 09:4x `pytest tests/acceptance/test_b4_online_offline.py` (30 days, paced 3,000x; ~25 min; log
  .data/logs/test-b4.log). The 2-day smoke passed (PULSE_B4_DAYS=2). Phase 7 code: flink/jobs/iceberg-sink
  (IcebergSinkJob, FeatureBackfillJob, IcebergMaintenance, Lake), src/pulse/offline/lake.py.
