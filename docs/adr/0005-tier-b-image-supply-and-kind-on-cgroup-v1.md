# 0005: Tier B image supply through host-side pull-through caches; kind on cgroup v1

- **Status:** accepted
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phase 0 spikes 3, 6, 7

## Context

Measured in Phase 0 ([environment.md](../environment.md)):

1. kind node containers cannot reach the egress proxy, so containerd inside the nodes cannot pull images.
2. Docker Hub allows 100 anonymous pulls per hour on a shared IP (49 left when measured); ECR Public returns "Data limit exceeded".
3. The host runs cgroup v1 and drops `CAP_SYS_RESOURCE`, so kubelet 1.37 refuses to start, and then every pod sandbox fails because nobody may lower `oom_score_adj`.

## Decision

- Run **pull-through caches** (`registry:3.1.2`) on the **host network** for docker.io, quay.io, ghcr.io, registry.k8s.io and public.ecr.aws, plus a plain registry on :5010 for PULSE's own images. Mount containerd `hosts.toml` mirror files into every kind node (`infra/kind/certs.d/`).
- Patch kind: kubelet `failCgroupV1: false`; containerd `restrict_oom_score_adj = true`.
- Prefer non-Docker-Hub registries when the same image exists there (e.g. Chaos Mesh from ghcr.io); never depend on ECR Public.

## Alternatives considered

| Option | Why not |
|---|---|
| `kind load docker-image` for each image | Copies each image into every node (4× disk), needs a hand-maintained image list, breaks for charts that pull images we did not anticipate |
| Proxy settings inside the nodes | The proxy listens on the host's loopback only; nodes cannot reach it |
| Older Kubernetes (≤ 1.34) to keep cgroup v1 support by default | Still needs the `oom_score_adj` fix, and loses 3 minor versions |
| Single-node kind | Not "genuinely distributed" (PLAN.md §1) |

## Consequences

- First pulls of an image are slow (through the proxy); later cluster rebuilds are fast (cache volumes persist).
- `make cluster-up` must start dockerd checks and the mirrors first.
- The kind patches are environment-specific; on a cgroup v2 machine they are harmless.

## What would change this

Direct internet access from containers, authenticated Docker Hub pulls, or a cgroup v2 host.
