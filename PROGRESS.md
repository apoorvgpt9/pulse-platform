# PULSE build progress (durable memory)

> After any context reset: read this file and `git log --oneline | head -30` before anything else.
> Rules live in PLAN.md §2. Status classification lives in docs/STATUS.md.

## Current phase

**Phase 0: scaffold, probes, compatibility matrix, budgets** (started 2026-11-30)

## Next action

Finish Phase 0 probes, write docs/environment.md, then compatibility matrix + image check.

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
| 0 | Scaffold, probes, compatibility matrix, budgets | in progress | |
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
- Outbound HTTPS via proxy; Maven Central, PyPI, Apache downloads/archive, GitHub API, Docker Hub,
  quay.io, ghcr.io, registry.k8s.io, dl.k8s.io, HashiCorp releases reachable.
  `download.valkey.io` and `builds.clickhouse.com` return 403 (policy).

## Verified (with command)

(none yet)

## Blockers

(none yet)

## Long-running jobs

(none)
