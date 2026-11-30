# 17. Security on streams

> **In one sentence:** every PULSE service is its own Kafka principal with exactly the access `config/acls.yaml` grants it, every connection at Tier B is mutual TLS, no person's identity ever enters a stream (only HMAC tokens do), and no secret ever enters Git.

## In one picture

```mermaid
flowchart LR
  ACL["config/acls.yaml<br/>(one file, reviewed in PRs)"]
  ACL -->|tools/gen_strimzi.py| KU["Tier B: Strimzi KafkaUsers<br/>mTLS + simple ACLs"]
  ACL -->|terraform yamldecode| IAM["Tier C: IAM policies<br/>MSK SASL/IAM + Pod Identity"]
  subgraph Principals["one principal per service"]
    FT[flink-temporal] --- FF[flink-features] --- DS[decision-service] --- DZ[debezium] --- RA[review-api]
  end
  KU --> Principals
  IAM --> Principals
  Principals -->|"read / write only<br/>what is listed"| T[(topics, groups,<br/>transactional ids)]
```

## The problem

The streams carry sensitive data: what treatment a member is about to have, how much it costs, and how likely the insurer thinks it is fraud. Kafka's default is that anyone who can connect can read and write everything. One leaked credential, or one buggy job that writes to the wrong topic (a feature job publishing *decisions*), would compromise the whole platform.

There is also the law. A member can ask to be forgotten, yet the insurer must keep claim records, and the fraud models are trained on logged feature vectors that must stay reproducible (S7). Deleting rows from an append-only log and a lakehouse is impractical; the design has to make deletion unnecessary.

## How it works

### Concepts first

- **Authentication** says who a client is; **authorisation** says what it may do. Kafka authenticates with TLS client certificates (mTLS), SASL passwords or (on AWS) IAM, and authorises with **ACLs**: principal × resource (topic, group, transactional id, cluster) × operation (Read, Write, Describe...).
- **Least privilege**: each principal gets only what its job needs. A consumer needs Read on its topics *and* on its consumer group; an exactly-once producer needs Write on its **transactional-id prefix**.
- **Pseudonymisation**: replacing an identifier by a token that cannot be reversed without a key. PULSE's tokens are keyed HMAC-SHA256; identity lives only in a vault whose rows are encrypted with a per-member key. **[Crypto-shredding](../glossary.md#crypto-shredding)** erases a member by destroying that key: every token in every log becomes unlinkable, without rewriting the logs.

```mermaid
sequenceDiagram
  autonumber
  participant C as decision-service pod
  participant B as broker (Strimzi)
  participant A as authorizer (simple ACLs)
  C->>B: TLS ClientHello + client certificate (CN=decision-service)
  B->>B: verify against the clients CA
  B-->>C: TLS established, principal User:CN=decision-service
  C->>B: Fetch preauth.enriched (group decision-service)
  B->>A: Read topic preauth.enriched? Read group decision-service?
  A-->>B: ALLOW (both listed)
  C->>B: Produce to decisions inside transaction decision-service-0
  B->>A: Write topic decisions? Write transactionalId decision-service*?
  A-->>B: ALLOW
  C->>B: Produce to features.updates
  B->>A: Write topic features.updates?
  A-->>B: DENY: TopicAuthorizationException
```

### How it works here

- **One file defines access.** `config/acls.yaml` lists, per service, the topics it reads and writes, its consumer groups (or group prefixes), and its transactional-id prefixes. `tools/gen_strimzi.py` renders it into Strimzi `KafkaUser` resources (Tier B); the Terraform `workload-identity` module turns the *same file* into IAM policies for MSK (Tier C). Adding a service means adding its entry; nothing else gets access by default.
- **Each Flink job is its own principal** (`flink-temporal`, `flink-features`, `flink-sla`, `flink-iceberg`) even in one session cluster: an init container writes one client properties file per principal, and each job reads its own (`--kafka-properties-file`). An honest limit: the TaskManager pods can read all four files. At Tier C each job runs in application mode with its own service account and IAM role.
- **mTLS on every listener** at Tier B, `simple` authorisation, **no superuser**. The test principal `harness` reaches the brokers from the host through a TLS node-port listener for B2 and B5; it is still mTLS, with hostname verification off (the advertised addresses are kind node IPs), and it would not exist in production.
- **Tokens only.** Producers tokenise at the edge: `member_token` and contact tokens are HMAC-SHA256 values (ADR 0001, C2/C12). `tests/contract/test_schemas.py::test_no_plaintext_personal_data_in_any_schema` rejects PII-shaped fields in every schema, so a plaintext name cannot be added to a topic by accident.
- **Secrets never in Git.** Tier B's passwords are generated in the cluster (`tools/kind/secrets.sh`); Kafka certificates are issued by the operator; the RDS master password at Tier C is managed by RDS in Secrets Manager, and applications use IAM database authentication. `gitleaks` scans the whole history in `make lint` and in CI. Tier A uses fixed, obviously local development credentials (ASSUMPTIONS A-11).
- **Supply chain.** Every downloaded binary is pinned by SHA-256 in `tools.lock.json`, checked against the upstream checksum where one is published (`tests/contract/test_supply_chain.py` enforces pinning); images are built offline from pinned base images; Python dependencies are locked (`uv.lock`); the security workflow adds pip-audit, Trivy and OWASP Dependency-Check. Dependency-Check fails the build on any vulnerability rated CVSS 9 or higher; a risk the owner accepts is a suppression with its reason and an expiry date (`.github/dependency-check-suppressions.xml`), so it fails again when that date passes.

```mermaid
flowchart TB
  subgraph Edge["Hospital gateway (edge)"]
    PII["name, phone, member id"] --> TOK["tokeniser<br/>HMAC-SHA256, key never leaves"]
  end
  TOK -->|member_token, contact tokens| K[(Kafka topics)]
  K --> L[(Iceberg lake)]
  K --> F[feature logs, decisions]
  PII -->|encrypted with a per-member key| V[(pii_vault)]
  ERASE["erasure request"] -->|destroy the member's key| V
  V -.->|"tokens now unlinkable<br/>everywhere, no log rewritten"| K
```

```mermaid
flowchart LR
  Y["acls.yaml entry:<br/>decision-service<br/>read: preauth.enriched ...<br/>write: decisions ...<br/>transactional_id_prefixes: decision-service"]
  Y --> S1["KafkaUser decision-service<br/>Read+Describe topic preauth.enriched<br/>Write+Describe topic decisions<br/>Read group decision-service<br/>Write+Describe transactionalId decision-service*"]
  Y --> S2["IAM policy pulse-national-decision-service<br/>kafka-cluster:ReadData on topic/.../preauth.enriched<br/>kafka-cluster:WriteData on topic/.../decisions<br/>kafka-cluster:AlterGroup on group/.../decision-service<br/>kafka-cluster:AlterTransactionalId on transactional-id/.../decision-service*"]
```

## See it run

- **The ACLs bite.** During the Tier B bring-up the Iceberg sink failed with `TopicAuthorizationException` on `policy.changes`: the lake archives every stream, but `acls.yaml` had not granted `flink-iceberg` that topic. The fix was one line in `config/acls.yaml`, re-rendered and re-synced (commit 9685f92); nothing else could have granted it.
- **B2's lag sampler** needed only `Describe` on five consumer groups to read their committed offsets; `acls.yaml` gained a `describe_groups` list for the `harness` principal rather than a broad grant.
- **Every service ran under its own certificate** in the smoke test, B2 and B5 (`kubectl -n pulse get kafkausers`: 11 principals, including the test-only `harness`).
- **Secrets scanning:** `gitleaks` over the full history is clean (`make lint`). One near miss is recorded: a generated explanation example once contained a value shaped like an API key (a member token); it is now elided in the committed example.
- **Dependencies:** `pip-audit` over the 300-odd locked Python packages: no known vulnerabilities (2026-11-30).

## Why this way

- **ADR 0020 (security on streams)**: mTLS with operator-issued certificates rather than SASL/SCRAM passwords to distribute and rotate; one principal per service rather than a shared one.
- **ADR 0001, C2 and C12**: tokens and crypto-shredding reconcile "the right to be forgotten" with append-only logs and reproducible models.
- *Rejected: a superuser for operations.* Every operation goes through a named principal; break-glass access is a Kubernetes admin role, audited.
- *Rejected: sealed-secrets in Git for one generated cluster.* Designed for Tier C (External Secrets from AWS Secrets Manager; the IAM role is in the Terraform) and recorded as a gap at Tier B.

## What breaks if…

| If… | Then… | Detected by |
|---|---|---|
| a new service is deployed without an ACL entry | every request fails with an authorisation error | the service's logs; its consumer group never appears |
| a job's ACL misses one topic | that job fails at start or at its first read | `TopicAuthorizationException` (seen with the Iceberg sink) |
| a certificate expires or rotates | clients that cached keystores reconnect with the old one and fail | TLS handshake errors; rotation is planned with job restarts |
| a PII field is added to a schema | the contract test fails in CI | `test_no_plaintext_personal_data_in_any_schema` |
| a credential is committed | `gitleaks` fails `make lint` and CI | the secrets job of `security.yml` |
| a dependency has a critical known vulnerability (CVSS 9 or higher) | the `java-dependencies` job fails; upgrade, or the owner accepts it for a set time | OWASP Dependency-Check in `security.yml` |

## Check yourself

1. Which ACLs does an exactly-once producer need beyond Write on its topic?
   <details><summary>Answer</summary>Write and Describe on its transactional-id (PULSE: a prefix per service), plus Describe on the topics; consumers additionally need Read on their consumer group.</details>
2. Why can PULSE keep logged feature vectors after a member asks to be erased?
   <details><summary>Answer</summary>They contain only numbers and HMAC tokens. Identity is in the vault, encrypted with a per-member key; destroying the key makes every token unlinkable to the person (crypto-shredding), so the logs need no rewriting.</details>
3. How do Tier B and Tier C get the same access rules from one file?
   <details><summary>Answer</summary>`config/acls.yaml` is rendered into Strimzi KafkaUsers by `tools/gen_strimzi.py` and decoded by Terraform into IAM policies for MSK; both list exactly the same topics, groups and transactional-id prefixes.</details>
4. What is weaker about Flink's session cluster than application mode, security-wise?
   <details><summary>Answer</summary>All jobs share TaskManager pods, so each pod can read every job's client properties file and certificate; application mode gives each job its own pods, service account and identity.</details>
5. Why is the `harness` principal acceptable in a test cluster but not in production?
   <details><summary>Answer</summary>It reads every topic and writes the input topics from outside the cluster, for load generation and reconciliation. Production has no reason for an external principal with that reach.</details>
