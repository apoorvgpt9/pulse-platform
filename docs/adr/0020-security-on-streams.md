# 0020: Security on streams: one principal per service, mTLS everywhere at Tier B, secrets never in Git

- **Status:** accepted (Tier B manifests in Phase 11; Tier A runs without TLS by design)
- **Date:** 2026-11-30
- **Deciders:** PULSE build, Phases 2 and 11

## Context

The streams carry pseudonymous but sensitive data: member tokens, diagnoses, amounts, fraud scores. One leaked credential with broad access would expose all of it, and one misbehaving service could write to topics it has no business touching (a feature job writing decisions). Kafka's default is "anyone who can connect can do anything". The platform must also run tests and chaos experiments against the cluster without weakening the production design.

## Decision

- **One Kafka principal per service**, rendered from `config/acls.yaml` into Strimzi `KafkaUser` resources by `tools/gen_strimzi.py`, with least-privilege ACLs: the topics it reads, the topics it writes, its consumer group, and its transactional-id prefix. Each Flink job is its own principal (`flink-temporal`, `flink-features`, `flink-sla`, `flink-iceberg`), even though they share one session cluster: the init container writes one client properties file per principal, and each job reads its own (`--kafka-properties-file`).
- **mTLS on every listener** at Tier B: the Strimzi cluster CA signs broker and user certificates; clients present their `KafkaUser` certificate. `simple` authorization with **no superuser**.
- **Secrets never in Git**: `tools/kind/secrets.sh` generates random Postgres, S3 and Lakekeeper credentials in the cluster at cluster-up (idempotent; it never rotates under running services). KafkaUser certificates are issued by the operator. Pods read secrets as files or environment variables; Flink's keystore passwords go into a client properties file, never into job arguments.
- **A test principal** (`harness`) reaches the brokers from the host through a TLS node-port listener, for B2/B5 load and ground-truth checks. It is still mTLS; only hostname verification is off, because the advertised addresses are kind node IPs. It would not exist in a production deployment.
- **Pseudonymous identifiers** (ADR 0001 C12): members and contacts appear only as keyed HMAC tokens; contract tests reject PII-shaped fields.
- **cert-manager** issues certificates for PULSE's own HTTPS endpoints (a self-signed issuer at Tier B). Kafka's TLS uses Strimzi's CA.
- Tier A runs PLAINTEXT on localhost with local-only development credentials (`config/profiles/local.yaml`, ASSUMPTIONS A-11): the single-user laptop tier.

## Alternatives considered

| Option | Why not |
|---|---|
| SASL/SCRAM passwords instead of mTLS | Passwords to distribute and rotate; mTLS certificates come from the operator with rotation built in |
| One shared principal for all PULSE services | A leak or bug in any service compromises every topic |
| Sealed-secrets or External Secrets in Git | Needed when secrets must be declared in Git (multi-cluster); one generated kind cluster does not need them. Designed only, recorded as a gap |
| OPA / policy controller for Kafka | Simple ACLs express everything PULSE needs |

## Consequences

- Adding a service means adding its entry to `config/acls.yaml`; nothing else gets access by default.
- The KafkaUser secrets live in the Kafka cluster's namespace, so every Kafka client (Connect, Flink, the services) runs in namespace `pulse`; data stores live in `pulse-data`.
- Certificate rotation restarts clients that cache keystores (Flink reads them at job start): rotation is a planned operation.
- Gaps: no encryption at rest beyond the volume's own; sealed-secrets not used; Tier A has no TLS.

## What would change this

Multiple clusters or a real cloud (Tier C): secrets from AWS Secrets Manager through External Secrets, IAM-authenticated MSK instead of mTLS, KMS for encryption at rest.
