# PULSE build progress (durable memory)

> After any context reset: read this file and `git log --oneline | head -30` before anything else.
> Rules live in PLAN.md §2. Status classification lives in docs/STATUS.md.

## Current phase

**Phase 1: requirement conflicts ADR + domain + generator** (Phase 0 done 2026-11-30)

## Next action

Phase 1: write docs/adr/0001-requirement-conflicts.md, then the deterministic generator
(src/pulse/generator/) with file and Kafka modes; DoD = same seed -> identical multiset (test) and
10x dev peak held (chart).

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
| 1 | Requirement conflicts ADR + domain + generator | pending | |
| 2 | Streaming backbone and stream contracts | pending | |
| 3 | CDC and the temporal policy join | pending | |
| 4 | Flink feature jobs | pending | |
| 5 | Decision service, exactly once | pending | |
| 6 | ML lifecycle and responsible AI | pending | |
| 7 | Iceberg history, offline store, replay, backfill | pending | |
| 8 | Human review queue and SLA timers | pending | |
| 9 | Real-time analytics and the explain API | pending | |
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

## Blockers

(none)

## Key decisions so far

Apicurio (ADR 0002), Lakekeeper on RustFS (0003), version matrix (0004), mirrors + kind patches (0005),
resource budget + Tier B profiles (0006). B1 budget: p99 < 1000 ms, design 700 ms (ASSUMPTIONS.md §1).
Planned ADR numbering 0007-0030 is listed in docs/adr/README.md.

## Long-running jobs

(none)
