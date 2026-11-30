# PULSE build progress (durable memory)

> After any context reset: read this file and `git log --oneline | head -30` before anything else.
> Rules live in PLAN.md §2. Status classification lives in docs/STATUS.md.

## Current phase

**Phase 11-12: Tier B (kind) bring-up, then B2 + B5 at Tier B** (Phases 0-10 done; B1 + B5 PASS at Tier A)

## Next action

1. Tier A is STOPPED (`make local-down`) while kind runs (memory, ADR 0006). Restart with `make local-up`.
2. kind cluster `pulse` up (11:41); images built: localhost:5010/pulse/{services,flink,connect}:150fbf9
   (tools/images/build.sh; .data/images/TAG). Gitea + Argo CD installed; secrets generated
   (tools/kind/secrets.sh); GitOps repo pushed (tools/kind/gitops-push.sh -> gitea pulse-admin/pulse-gitops);
   root app applied (infra/gitops/root.yaml). Watch: .data/logs/wait-apps.log; `kubectl -n argocd get applications`.
3. After all apps are Synced/Healthy: tools/kind/host-access.sh (harness certs, port-forwards, /etc/hosts lake
   names), lake init from the host (`lake.init("http://lakekeeper.pulse-data.svc:8181")` with the kind-host env),
   then `pytest tests/kind/test_e2e_smoke.py` (make e2e-b-smoke), `tests/kind/test_b2_chaos.py` (B2), B5 at Tier B.
4. Then: Phase 13 remainder (stress ramp, KEDA/autoscaler charts), Phase 14 cut (ADR 0027, runbook written),
   Phase 15 (Terraform validate + CI workflows), Phase 16 (demo-fast/demo), 17 (docs: chapters 05, 16-22,
   README, Mermaid count >= 80), 18 (VERIFICATION.md from a fresh clone).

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
| 7 | Iceberg history, offline store, replay, backfill | **done** | `pytest tests/acceptance/test_b4_online_offline.py` PASS (30 d, 61,051 vectors: 0 skew, backfill 0 diff, S7 54,687/54,687, lake exactly once) |
| 8 | Human review queue and SLA timers | **done** | `SlaFunctionTest` 7/7 (fake clock); `pytest tests/integration/test_review_sla.py` 3/3 (race 40/40, timers lose to reviewers) |
| 9 | Real-time analytics and the explain API | **done** | `pytest tests/acceptance/test_b7_explain.py` 2/2 (B7 30/30 complete, analytics exact) |
| 10 | Observability and SLOs | **done** | `pytest tests/integration/test_tracing.py` PASS (12/12 chains); `make slo-check` (50 rules) |
| 11 | Kubernetes platform and GitOps | pending | |
| 12 | Chaos and schema evolution under load | in progress | B5 PASS at Tier A (`pytest tests/acceptance/test_b5_schema_evolution.py`); B2 + B5 at Tier B pending |
| 13 | Performance and capacity | in progress | B1 PASS at Tier A: p99 174 ms at 10x peak (`pytest tests/acceptance/test_b1_load.py`); ramp/KEDA/cost pending |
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
