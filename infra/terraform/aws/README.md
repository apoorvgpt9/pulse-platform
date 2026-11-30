# PULSE on AWS (Tier C): validated only

This Terraform describes one PULSE region on AWS for the `national` profile (`config/rates/national.yaml`). It has
**never been applied**: `make iac-validate` checks it (fmt, `terraform validate` against the pinned AWS provider,
TFLint, Trivy misconfiguration scan at MEDIUM and above), and CI runs the same checks (`.github/workflows/iac.yml`).
The account id in `national.tfvars` is the AWS documentation example.

| Tier B (kind) | Tier C (this tree) | Module |
|---|---|---|
| kind, 4 nodes | EKS, private endpoint, KMS-encrypted secrets, Pod Identity | `modules/eks` |
| Strimzi Kafka, mTLS KafkaUsers | MSK, SASL/IAM; IAM policies generated from `config/acls.yaml` | `modules/msk`, `modules/workload-identity` |
| CloudNativePG | Aurora PostgreSQL 16, logical replication for Debezium, IAM DB auth | `modules/datastores` |
| Valkey | ElastiCache for Valkey, Multi-AZ, IAM users | `modules/datastores` |
| RustFS | S3 (SSE-KMS, versioned, TLS-only, access logs) | `modules/lake` |
| local registry :5010 | ECR (immutable tags, scan on push) | root `main.tf` |

Argo CD reconciles the same `infra/gitops` tree as at Tier B, minus the components AWS now provides.
The decision on what stays on Kubernetes and what becomes managed is in ADR 0019; the security model in ADR 0020.
Prices and sizing are in `docs/learn/19-performance-and-capacity.md` (labelled estimates).

```bash
make iac-validate
```

What applying it would still need (recorded in `docs/STATUS.md`): a state bucket (the commented `backend "s3"`
block in `versions.tf`), the admin role, the second region's tfvars for failover (ADR 0027), and a pass over the
Kafka, Aurora and Valkey versions current at the time.
