# 0019: Tier B on kind: operators and an Argo CD app-of-apps synced from an in-cluster Gitea

- **Status:** accepted (Phase 11)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 0 (spikes 3, 6, 7) and 11

## Context

Tier B must show the platform running "genuinely distributed": several Kafka brokers that can die, a Flink cluster under an operator, pods that chaos experiments can kill. It has to fit one 4-core, 15.7 GiB machine without swap (ADR 0006), with no internet access from the cluster's nodes (ADR 0005), and be rebuilt from zero by one command. The desired state must live in Git, and the cluster may not hold GitHub credentials.

## Decision

- **kind**, 1 control plane and 3 workers (`infra/kind/cluster.yaml.tmpl`), patched for cgroup v1 and the sandbox's missing `CAP_SYS_RESOURCE` (ADR 0005). Images come through host-side pull-through caches; PULSE's own images go to a local registry (`localhost:5010`).
- **PULSE images built offline** (`tools/images/build.sh`): the services image installs a resolved dependency subset into a site-packages directory on the host (`uv pip install --target --python-platform`), because build containers cannot reach the package index. The Flink image adds the job jars and Hadoop client; the Connect image adds the Debezium plugin.
- **GitOps: an Argo CD app-of-apps** (`infra/gitops/root.yaml` → `apps/`), reconciled from an **in-cluster Gitea** repository. `tools/kind/gitops-push.sh` assembles that repository from `infra/gitops` (Applications, values, platform manifests), the Kafka resources rendered from `config/` (`infra/strimzi`), and **vendored operator charts** (`helm pull` on the host; they live only in the generated repository). Sync waves order the components: operators (0), Kafka and the data tier (1), Connect, Flink jobs and services (2), add-ons such as Chaos Mesh (3).
- **Operators**: Strimzi 1.3.1 (Kafka 4.3.2, 3 KRaft dual-role nodes, ADR 0007), Flink Kubernetes Operator 1.16.1 with the autoscaler (one session cluster; the four jobs as `FlinkSessionJob` resources, jars served in-cluster), CloudNativePG 1.30.2 (one Postgres: decisions, outbox, review, policy admin, registry, Lakekeeper), KEDA 2.21.1 (scales the decision-service StatefulSet on lag), cert-manager 1.21.3, and Chaos Mesh 2.8.9 for B2.
- **Stateful identities**: the decision service is a StatefulSet; the pod ordinal is its instance id, so its `transactional.id` and static group membership survive restarts (ADR 0008).
- **Namespaces**: `pulse` for everything that talks to Kafka (KafkaUser secrets are namespaced, ADR 0020), `pulse-data` for data stores, one per operator.
- `make cluster-up` runs `tools/kind/cluster-up.sh` end to end, then waits for every Application to be Synced and Healthy; `make cluster-down` deletes the cluster (mirror caches persist).

## Alternatives considered

| Option | Why not |
|---|---|
| Rendered manifests committed to the project repository | Megabytes of generated YAML (CRDs) in every diff; vendoring charts into the generated repository keeps the source small |
| Argo CD pulling charts from upstream repositories | The cluster has no internet access |
| Helm releases applied by a script (no GitOps) | No drift detection or self-heal; the plan requires GitOps |
| Flux | Equally capable; Argo CD was proven in spike 7 and its UI helps the demos |
| One FlinkDeployment per job (application mode) | Four JobManagers and four TaskManagers do not fit the memory budget; one session cluster does |
| minikube or k3d | kind is what the Flink operator and Strimzi test against, and spike 3 proved it here |

## Consequences

- The GitOps repository is generated, so a change goes: edit `infra/gitops` or `config/`, then `tools/kind/gitops-push.sh`; Argo CD syncs within its polling interval.
- The memory budget (ADR 0006) is tight: Tier A must be stopped while Tier B runs.
- Tier B differs from Tier A only in endpoints and security (`config/profiles/kind.yaml`), not in code.

## What would change this

More memory (run Prometheus and Grafana in the core profile), or a real cloud (Tier C: managed Kafka and Flink replace the operators; the GitOps layout stays).

## Addendum (Phase 11 bring-up, 2026-11-30)

Bringing the platform up from Git found twelve configuration bugs, each fixed in Git; chapter 16 lists them. Two of them are lessons about GitOps itself:

- **Never declare a field an autoscaler owns.** With `replicas: 2` in the StatefulSet manifest, Argo CD's self-heal reverted every KEDA scaling action. The manifest now has no `replicas`, and the Application ignores `/spec/replicas`.
- **A failed sync retries at its original revision.** A fix pushed to Git is not picked up until the failed operation is terminated or succeeds.

A from-zero rebuild (`make cluster-down cluster-up e2e-b-smoke`) also found two start-order bugs: the registry started before its database, and the slim image could not set up the lake. Both are fixed so that `cluster-up` needs no manual step (STATUS records the clean run).
