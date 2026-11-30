# PULSE build progress (durable memory)

> After any context reset: read this file and `git log --oneline | head -30` before anything else.
> Rules live in PLAN.md §2. Status classification lives in docs/STATUS.md.

## CHECKPOINT: paused by the owner on 2026-11-30 at 13:27 UTC (resume from here)

**State at the pause:** everything is committed and pushed on `claude/determined-hamilton-d0xfoe` (no PR, see
below). No process is running: the kind cluster was deleted (`make cluster-down`) and Tier A is stopped. The
container is ephemeral: `.data/` and `.tools/` will be gone in a new session; `make setup` restores the tools.

**Done and verified** (details and evidence in docs/STATUS.md and docs/_generated/demo/index.md):
- Tier A: B1 (p99 174 ms at 10x dev peak), B3, B4 (30 days, 0 skew), B5, B7, every integration test.
- Tier B (kind, Argo CD): e2e smoke 469/469, **B2 PASS** (0 lost, 0 duplicated, lake = topic, recovery within
  120 s), **B5 PASS**, **KEDA** scale-out/in on lag PASS, Flink autoscaler rescaled under load (events saved).
- Phase 15 (validated only): `make iac-validate` clean (terraform fmt/validate, TFLint, Trivy MEDIUM+);
  6 GitHub workflows, actionlint clean; pip-audit of the lock: no known vulnerabilities.
- Phase 14: B6 a recorded cut; MirrorMaker 2 + region B + lease validated server-side (`make dr-validate`).
- Phase 13: cost estimate (`tools/cost_model.py`, ~2,533 USD/month, dated list prices).
- Phase 16 tooling: `tools/demo.py` (`make demo-fast`, `make demo`, evidence index).
- Phase 17: README, all 23 chapters, 30 ADRs, glossary; `make docs-check` passes (81 Mermaid diagrams render,
  16 charts, links) and `mkdocs build --strict` passes. `make lint typecheck test` green (2026-11-30 13:1x).

**Not done yet, in this order (each is one command plus recording the result):**
1. **Phase 11 DoD, clean from-zero run.** `make cluster-down cluster-up e2e-b-smoke` (about 25 min; needs
   ~11.5 GiB RAM, Tier A stopped; start dockerd first, see below). Attempt 1 (13:08) found two start-order
   bugs, both fixed and committed (registry waits for its database: baf4b90; lake init without pyarrow:
   d2cad51). Attempt 2 with the fixes was **interrupted by the pause** at the Argo CD sync stage (log kept as
   .data/logs/from-zero-attempt2-interrupted.log, lost with the container). Record the result in the STATUS
   row "make cluster-up from zero"; then `make cluster-down`.
2. **Phase 13 stress ramp.** `make local-up` then `make stress` (tests/load/test_stress_knee.py, ~30 min,
   machine to itself). Then: fill chapter 19 at the marker `<!-- stress-results -->` (table of steps + the
   chart `stress-throughput-vs-latency.png`), add ADR addenda (0009 parallelism, 0021 partition count: 12
   kept or changed from the knee), update the STATUS row "Stress ramp", `tools/demo.py index`, `make local-down`.
   First Tier A use of the new `lake.init` (SigV4 bucket PUT, verified only against Tier B RustFS so far)
   happens in B4/B7: if it fails at Tier A, check the `s3.region`/endpoint in config/profiles/local.yaml.
3. **Phase 16/18 fresh-clone verification.** With Tier A and kind both down: `tools/verify_fresh_clone.sh`
   (clones HEAD into .data/fresh, hard-links .tools, runs `make setup lint typecheck test local-up demo-fast
   docs-check local-down`, writes docs/VERIFICATION.md, which is a placeholder now). demo-fast must be under
   15 minutes: if it is not, reduce `FAST` in tools/demo.py and record it (ASSUMPTIONS A-18).
4. **Finish:** STATUS "Last updated" and rows for steps 1-3, PROGRESS phase table, commit + push (trailers),
   then the final summary (verified / validated only / designed only). No PR unless the owner asks.

**Watch out for:** the session's disk allowance (it filled twice: `docker builder prune -af`,
`docker image prune -af`, and rebuild the kind cluster between long test sessions, because `policy.changes`
grows by a fresh seed per test run); never run Tier A and Tier B together (memory); Chaos Mesh tc-based
actions cannot run on this kernel (no netem); `kubectl port-forward` dies on resets (tools/kind/pf-loop.sh).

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
| 11 | Kubernetes platform and GitOps | **done, DoD rerun pending** | bring-up + `make e2e-b-smoke` 469/469; clean from-zero rerun interrupted by the pause (checkpoint step 1) |
| 12 | Chaos and schema evolution under load | **done** | `make chaos` B2 PASS; `make b5-kind` B5 PASS (Tier B); B5 PASS at Tier A |
| 13 | Performance and capacity | **mostly done** | B1 PASS; `make autoscale-kind` KEDA PASS; Flink autoscaler events; `tools/cost_model.py`; **stress ramp not run** (checkpoint step 2) |
| 14 | Two-region failover | **cut (recorded)** | B6 cut 3; `make dr-validate` (server-side dry run); ADR 0027; runbook |
| 15 | Terraform and CI hardening | **done (validated only)** | `make iac-validate` clean; actionlint clean (6 workflows) |
| 16 | Acceptance and demo | **tooling done** | `tools/demo.py`; `make demo-fast` not yet run end to end (checkpoint step 3) |
| 17 | Documentation | **done except ch.19 stress results** | `make docs-check` + `mkdocs build --strict` pass (81 diagrams, 23 chapters, 30 ADRs, 16 charts) |
| 18 | Final verification and handoff | pending | checkpoint steps 3-4; docs/VERIFICATION.md is a placeholder |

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

None (paused 2026-11-30 13:27 UTC; the kind cluster was deleted, Tier A stopped).
