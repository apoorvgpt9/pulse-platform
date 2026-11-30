# Build environment (probed in Phase 0)

> **In one sentence:** PULSE was built on a 4-core, 16 GB cloud VM with no swap, cgroup v1, a TLS-intercepting egress proxy and a few blocked hosts; everything below was measured, and the raw probe is in [`_generated/environment-probe.txt`](_generated/environment-probe.txt).

Re-run the probe with `tools/probe_env.sh > docs/_generated/environment-probe.txt`.

## Machine

| Fact | Value | Why it matters |
|---|---|---|
| CPU | 4 vCPU, Intel Xeon @ 2.10 GHz, KVM guest, 1 thread per core | B1's target ("p99 < 1 s at 10× peak on a 4-core machine") is judged on exactly this |
| Memory | 15.7 GiB, **no swap** | The binding constraint (PLAN.md rule 16). Running out of memory kills processes instead of slowing them |
| Disk | ~54 GB free on `/` | Enough for images (each image is stored once in the mirror cache plus once per kind node that runs it) |
| OS / kernel | Ubuntu 24.04.5, Linux 6.18 | |
| cgroups | **v1** (`/sys/fs/cgroup` is tmpfs) | Kubernetes ≥ 1.35 kubelets refuse cgroup v1 unless `failCgroupV1: false` is set |
| Capabilities | `CAP_SYS_RESOURCE` is **dropped** (bit 24 clear in `CapEff`) | No process, not even root, may *lower* `oom_score_adj`. kubelet asks for negative scores for critical pods, so every kind sandbox failed until containerd's `restrict_oom_score_adj = true` was set |
| Docker | 29.9.3, overlayfs, cgroupfs driver; **daemon not running at start** | Started by hand: `nohup dockerd > <log> 2>&1 &` (rule 17). `make cluster-up` checks for it |
| Java | OpenJDK 21.0.13 | Flink 2.3 jobs target Java 21 |
| Python | 3.13 default, **3.12.3 at `/usr/bin/python3.12`**, uv 0.13 | The project pins 3.12 (PLAN.md rule 12) |
| Node / Go | Node 22, Go 1.24 | Node runs mermaid-cli for `make docs-check` |

## Network

Outbound HTTPS goes through a TLS-re-terminating egress proxy (`HTTPS_PROXY=http://127.0.0.1:36511`, CA bundle at `/root/.ccr/ca-bundle.crt`). What that meant in practice:

| Finding | Evidence | What PULSE does about it |
|---|---|---|
| `repo1.maven.org` returns intermittent **404s with a 1-byte body** from the CDN edge | 4/10 successful GETs of the same jar vs 10/10 from Google's mirror (probe file) | Gradle resolves from `maven-central.storage-download.googleapis.com` first, then Maven Central. Both serve identical, signed content |
| The GitHub **API and release pages** are blocked (403); release **assets** download fine via their redirect | `curl` of `api.github.com/repos/strimzi/...` → 403; `github.com/.../releases/download/...` → 200 | Versions are discovered from Helm indexes, the Go module proxy, Maven metadata, registry tag APIs and `raw.githubusercontent.com` (source files at release tags) |
| `download.valkey.io` and `builds.clickhouse.com` are blocked (403) | probe file | Valkey comes from Ubuntu's `valkey-server` 7.2 at Tier A; ClickHouse from `packages.clickhouse.com` (LTS tgz) |
| `packages.clickhouse.com` rejects Python's default User-Agent (403), `curl` works | `tools/fetch.py` first run | `tools/fetch.py` sends a generic `pulse-fetch/1.0` User-Agent (no personal data) |
| **Containers cannot reach the proxy** (it listens on the host's loopback) | `docker run` on the bridge network | Tier B nodes pull through **host-network pull-through caches** (see below) |
| **Docker Hub** anonymous limit is 100 pulls/hour on a *shared* egress IP; 49 were left when first measured | `ratelimit-remaining: 49;w=3600` | Every image is pulled from upstream once and then served by the local cache |
| **ECR Public** (`public.ecr.aws`) returns `toomanyrequests: Data limit exceeded` for this egress IP | mirror log | Argo CD's Redis image is replaced by `valkey/valkey` (Redis-compatible, and an image PULSE needs anyway) |
| The session injects placeholder `AWS_*` variables (`proxy-injected`) | `env` | Every Tier A process gets explicit local S3 settings; Polaris otherwise sent its S3 calls to real AWS (it failed safely with a 301) |

## Tier B image path

```mermaid
flowchart LR
  subgraph Host["Host (can reach the egress proxy)"]
    M1[pulse-mirror-5011<br/>docker.io cache]
    M2[pulse-mirror-5012<br/>quay.io cache]
    M3[pulse-mirror-5013<br/>ghcr.io cache]
    M4[pulse-mirror-5014<br/>registry.k8s.io cache]
    R[pulse-registry :5010<br/>PULSE's own images]
  end
  subgraph Kind["kind nodes (bridge 172.30.0.0/16)"]
    C[containerd<br/>/etc/containerd/certs.d/*/hosts.toml]
  end
  C -- "http://172.30.0.1:50xx" --> M1 & M2 & M3 & M4 & R
  M1 & M2 & M3 & M4 -- HTTPS via proxy --> UP[(Upstream registries)]
```

`tools/kind/mirrors.sh` starts the caches (`registry:3.1.2`, host network, each with its own debug port because the image's default `:5001` collides). `infra/kind/certs.d/` holds the containerd mirror files mounted into every node.

## Port map (Tier A)

Several components default to port **9000**: Quarkus management interfaces (Apicurio, Polaris), Lakekeeper's metrics server and the S3 API. PULSE assigns ports explicitly:

| Port | Process | Port | Process |
|---|---|---|---|
| 5432 | Postgres 16 | 8090 | Flink REST / UI |
| 6123 | Flink RPC | 8181/8182 | Polaris API / management (candidate only) |
| 6379 | Valkey | 8281 | Lakekeeper REST catalog |
| 8080 | process-compose API | 8781 | Apicurio management |
| 8081 | Apicurio registry (`/apis/ccompat/v7`) | 9000 | RustFS S3 API |
| 9092/9093 | Kafka broker / KRaft controller | 9180 | Lakekeeper metrics |
| 9250–9260 | Flink Prometheus reporters | | |

## What would change on a different machine

- With cgroup v2 and `CAP_SYS_RESOURCE`, the two kind patches are harmless no-ops and can be removed.
- With direct internet access, the mirrors are optional (they still save Docker Hub quota).
- With more RAM, Tier B can run all add-ons at once instead of per-stage profiles (see the resource budget in [ASSUMPTIONS.md](ASSUMPTIONS.md)).
