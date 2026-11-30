# 16. Kubernetes, operators and GitOps

> **In one sentence:** at Tier B the whole platform (Kafka, Postgres, Flink, the registry, the lake, the PULSE services, autoscaling and chaos tooling) is declared in a Git repository and kept true by Argo CD, while [operators](../glossary.md#operator) turn each declaration ("a 3-node Kafka", "4 Flink jobs") into running pods and keep them that way.

## In one picture

```mermaid
flowchart LR
  subgraph Host["Host (this machine)"]
    SRC["infra/gitops + config/*.yaml<br/>(project repository)"]
    PUSH["tools/kind/gitops-push.sh<br/>renders Strimzi resources,<br/>vendors charts, sets image tag"]
    REG[("localhost:5010<br/>PULSE images")]
  end
  subgraph Cluster["kind cluster (4 nodes)"]
    GIT[("Gitea<br/>pulse-gitops.git")]
    ARGO["Argo CD<br/>pulse-root (app of apps)"]
    OPS["Operators<br/>Strimzi · CNPG · Flink · KEDA ·<br/>cert-manager · Chaos Mesh"]
    PODS["Pods<br/>brokers, Postgres, JobManager,<br/>TaskManagers, decision service ..."]
  end
  SRC --> PUSH -->|git push| GIT
  ARGO -->|pull, diff, sync| GIT
  ARGO -->|apply custom resources| OPS
  OPS -->|create and heal| PODS
  PODS -->|pull images| REG
```

**[GitOps](../glossary.md#gitops)** in one line: the cluster pulls its desired state from Git and converges to it; nobody runs `kubectl apply` by hand.

## The problem

Kestrel's platform team has to answer, at any moment: *what is running, and is it what we meant to run?* With hand-applied manifests, the answer drifts. Someone scales a deployment during an incident and forgets it; a broker setting is changed in place; a new environment is built from a wiki page and comes out slightly different.

Stateful systems make it worse. Restarting a Kafka broker safely means checking partition leadership first; upgrading a Flink job means taking a [savepoint](../glossary.md#savepoint) first; a Postgres failover means promoting a replica. That knowledge has to live somewhere other than a runbook someone reads at 2 a.m.

## How it works

### Concepts first

- **Kubernetes** runs containers in **pods** on **nodes** and keeps *declared* objects true: a Deployment says "2 replicas", the controller makes it so.
- A **custom resource** extends the API: `Kafka`, `FlinkSessionJob`, `Cluster` (Postgres). An **operator** is a controller for one: it watches the resource and does what an expert would, in a loop (*reconcile*). Strimzi knows how to roll brokers one at a time; the Flink operator knows to take a savepoint before an upgrade; CloudNativePG knows how to fail over.
- **Argo CD** is a controller for *Git*: it compares the repository to the cluster (*diff*), applies the difference (*sync*), and, with **self-heal**, reverts manual drift. The **[app of apps](../glossary.md#app-of-apps)** pattern makes one Application whose only job is to create the others, so a cluster bootstraps from a single object.
- **Sync waves** order the bootstrap: operators (their custom resource definitions) before the resources that use them.

```mermaid
sequenceDiagram
  autonumber
  participant G as Git (Gitea)
  participant A as Argo CD
  participant K as Kubernetes API
  participant O as Strimzi operator
  participant P as Broker pods
  A->>G: fetch revision 82edc57
  A->>K: diff live vs desired (server-side)
  A->>K: apply Kafka, KafkaNodePool, KafkaUser...
  K-->>O: watch event: Kafka "pulse" changed
  O->>K: create StrimziPodSet, certificates, services
  K->>P: schedule pulse-dual-role-0..2
  O->>P: roll one broker at a time when config changes
  Note over A,K: self-heal: a manual change is reverted<br/>on the next comparison
```

### How it works here

**The cluster.** kind 0.33 with Kubernetes 1.37: one control plane and three workers, on a cgroup-v1 host (ADR 0005). The nodes cannot reach the internet through this machine's proxy, so `tools/kind/mirrors.sh` runs pull-through caches for Docker Hub, quay.io, ghcr.io, registry.k8s.io and ECR Public on the host network, plus a plain registry on `:5010` for PULSE's own images (built offline by `tools/images/build.sh`: `services`, `flink`, `connect`).

**The GitOps repository.** The cluster cannot reach GitHub either, so Git runs *inside* it (Gitea). `tools/kind/gitops-push.sh` assembles a self-contained repository: `infra/gitops` (Applications, Helm values, platform manifests), the Kafka topics and users rendered from `config/topics.yaml` and `config/acls.yaml`, and the operator charts vendored with `helm pull` (charts are never committed to the project repository). The image tag is the project's git commit.

```mermaid
flowchart TB
  ROOT["pulse-root<br/>(infra/gitops/root.yaml)"]
  subgraph W10["wave 10: operators"]
    CM[cert-manager] --- CNPG[cnpg-operator] --- FO[flink-operator] --- KE[keda] --- ST[strimzi-operator]
  end
  subgraph W20["wave 20: data"]
    D["data: CNPG Postgres + Database,<br/>Apicurio, Valkey, RustFS, Lakekeeper"]
    KA["kafka: Kafka (3 dual-role nodes),<br/>KafkaTopics, KafkaUsers"]
  end
  subgraph W30["wave 30: processing"]
    CO["connect: KafkaConnect + Debezium"]
    FJ["flink-jobs: session cluster + 4 FlinkSessionJobs"]
    SV["services: bootstrap Job, decision-service<br/>StatefulSet + KEDA, relay, notifier, review API"]
  end
  CH["wave 40: chaos-mesh"]
  ROOT --> W10 --> W20 --> W30 --> CH
```

**What each operator owns:**

| Operator | Custom resources PULSE declares | What it does for us |
|---|---|---|
| Strimzi 1.3.1 | `Kafka`, `KafkaNodePool`, `KafkaTopic`, `KafkaUser`, `KafkaConnect`, `KafkaConnector` | KRaft cluster, TLS certificates, per-service mTLS users with ACLs (chapter 17), Debezium |
| CloudNativePG 1.30 | `Cluster`, `Database` | Postgres 16 with logical replication; a separate database for Apicurio |
| Flink Kubernetes Operator 1.16.1 | `FlinkDeployment` (session), `FlinkSessionJob` ×4 | job submission from the jar server, savepoint upgrades, **the autoscaler** (chapter 19) |
| KEDA 2.21.1 | `ScaledObject` | decision-service replicas from consumer lag (2 to 4) |
| Chaos Mesh 2.8.9 | `PodChaos`, `NetworkChaos` | the B2 faults (chapter 18) |

**Secrets never enter Git.** `tools/kind/secrets.sh` generates random passwords in the cluster; Kafka client certificates are issued by Strimzi; the only test-side credential is the `harness` KafkaUser certificate that `tools/kind/host-access.sh` extracts for the host's tests.

```mermaid
flowchart LR
  subgraph A["Tier A: native processes"]
    A1["process-compose<br/>Kafka, Flink, Postgres, Valkey,<br/>Apicurio, Lakekeeper, RustFS,<br/>ClickHouse, Tempo, Prometheus"]
  end
  subgraph B["Tier B: kind + operators + GitOps"]
    B1["Strimzi Kafka (mTLS, ACLs)<br/>CNPG, Flink operator,<br/>KEDA, Chaos Mesh, Argo CD"]
  end
  subgraph C["Tier C: AWS (validated only)"]
    C1["EKS + Argo CD<br/>MSK (IAM), Aurora,<br/>ElastiCache, S3"]
  end
  A -->|"same code, same config/*.yaml"| B -->|"same GitOps tree, managed services"| C
  A -.->|"B1, B3, B4, B5, B7"| V1((verified))
  B -.->|"smoke, B2, B5"| V2((verified))
  C -.->|"terraform validate,<br/>tflint, trivy"| V3((validated))
```

## See it run

From the bring-up on 2026-11-30 (`kubectl -n argocd get applications`):

| Application | Sync | Health |
|---|---|---|
| cert-manager, cnpg-operator, flink-operator, keda, strimzi-operator | Synced | Healthy |
| data, kafka, connect, flink-jobs, services, chaos-mesh | Synced | Healthy |
| pulse-root | Synced | Healthy |

`make e2e-b-smoke` then drove a small day through the cluster from the host (`docs/_generated/kind/e2e-smoke.json`): **469 of 469 requests decided exactly once**, in Postgres and on the `decisions` topic, by pods Argo CD had created.

The bring-up (and the first from-zero rebuild) found twelve real configuration bugs, each fixed in Git and re-synced, plus one reasonable fear that proved unfounded (the KEDA row): they are the most useful part of this chapter.

| Symptom | Cause | Fix |
|---|---|---|
| `KafkaConnect` rejected | Strimzi's v1 API moved `group.id` and the storage topics to required spec fields | `spec.groupId`, `spec.*StorageTopic` |
| `KafkaTopic "--debezium-heartbeat..."` invalid | resource names must be RFC 1123; topic names need not be | names sanitised, `spec.topicName` keeps the real name |
| Apicurio crash-loops on `relation "outbox" already exists` | its SQL storage has its own `outbox` table, clashing with PULSE's in a shared database | a CNPG `Database` of its own |
| image not found | docker.io lacks the newer Apicurio tags | pull from quay.io |
| `jarURI scheme 'http' is not in the allowlist`, then `resolves to a restricted address` | the Flink operator's SSRF guard | allow http and in-cluster hosts (Tier B only) |
| a fix pushed but the old error persists | Argo CD retries a failed sync *at the same revision* | terminate the operation; auto-sync picks up the new commit |
| `spec.strategy.rollingUpdate: Forbidden` | server-side apply keeps the defaulted rolling-update fields when switching to `Recreate` | delete the Deployment once; Argo CD recreates it |
| Kafka Connect OOM-killed | 512 MiB is too little while Debezium streams a 147k-row snapshot | 768 MiB |
| KEDA cannot scale the decision service | the manifest's `replicas: 2` made Argo CD's self-heal revert every scaling action | no `replicas` in the manifest, `ignoreDifferences` on `/spec/replicas` |
| a patched field never reverts | Argo CD's server-side diff ignores fields another manager added | remove such patches explicitly |
| the decision service stays down after pausing KEDA | none: KEDA restores the minimum on resume | (verified, kept as a test step) |
| on a fresh `cluster-up`, the registry never becomes ready | Apicurio initialises its storage once, at start, and does not retry: it started before its database existed | an init container waits for the database; a liveness probe on the management port restarts it |
| the bootstrap Job fails with `No module named 'pyarrow'` | the slim services image cannot run the lake set-up, which used pyarrow only to create one bucket | a SigV4-signed bucket `PUT` over httpx (`pulse.offline.s3sign`), checked against AWS's published example |

## Why this way

- **ADR 0019 (kind, Argo CD, app of apps)**: one command builds the platform from Git, and the same tree targets EKS at Tier C. **ADR 0007 (Strimzi KRaft)**, **ADR 0013 (CNPG)**, **ADR 0009 (Flink and its operator)**.
- *Rejected: Helm charts applied by a script.* No drift detection, no self-heal, no record of what is running.
- *Rejected: Flink application mode, one cluster per job.* Isolation is better (and it is the Tier C design), but four JobManagers do not fit Tier B's memory budget (ADR 0006); a session cluster runs all four jobs.
- *Rejected: Flux.* Equivalent for this purpose; Argo CD's UI and app-of-apps pattern are easier to teach.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a workload's replica count is in Git *and* under an autoscaler | the two fight; scaling never sticks | replicas stuck at the manifest's value (found here with KEDA) |
| an operator's CRD is missing when a resource syncs | the sync fails ("not found") | sync waves; Argo CD retries with backoff |
| the in-cluster Git server is lost | Argo CD keeps the last state; no new changes apply | Application `ComparisonError` |
| someone `kubectl edit`s a managed field | self-heal reverts it within minutes | Argo CD history shows the sync |
| a pull-through mirror rate-limits | image pulls fail (`ImagePullBackOff`) | pod events; images are mirrored ahead of time |

## Check yourself

1. What does an operator know that a Deployment does not?
   <details><summary>Answer</summary>The application's own procedures: Strimzi rolls brokers one at a time and manages certificates; the Flink operator takes a savepoint before an upgrade; CloudNativePG promotes a replica on failure. A Deployment only knows "N copies of this pod".</details>
2. Why does the cluster have its own Git server?
   <details><summary>Answer</summary>The kind nodes cannot reach GitHub, and the cluster should not hold GitHub credentials. Gitea inside the cluster is the source Argo CD pulls from; a host script pushes to it.</details>
3. KEDA and Argo CD both want to set the decision service's replica count. How is that resolved?
   <details><summary>Answer</summary>Git does not declare the replica count at all, and the Argo CD Application ignores differences on `/spec/replicas`; KEDA (through its HPA) owns it.</details>
4. What are sync waves for?
   <details><summary>Answer</summary>Ordering: operators and their custom resource definitions (wave 10) must exist before the resources that use them (waves 20 and 30).</details>
5. A fix is pushed to Git but Argo CD keeps reporting the old error. Why might that be?
   <details><summary>Answer</summary>A failed sync operation is retried at the revision it started with; it has to be terminated (or succeed) before automated sync starts a new operation at the new revision.</details>
