output "eks_cluster_name" {
  description = "EKS cluster (Argo CD is bootstrapped into it as at Tier B)"
  value       = module.eks.cluster_name
}

output "msk_bootstrap_brokers" {
  description = "Kafka bootstrap for SASL/IAM clients"
  value       = module.msk.bootstrap_brokers_sasl_iam
}

output "aurora_endpoint" {
  description = "Aurora PostgreSQL writer endpoint"
  value       = module.datastores.aurora_endpoint
}

output "valkey_endpoint" {
  description = "ElastiCache for Valkey primary endpoint (TLS)"
  value       = module.datastores.valkey_endpoint
}

output "lake_bucket" {
  description = "Iceberg warehouse bucket"
  value       = module.lake.bucket
}

output "ecr_repositories" {
  description = "Image repositories (tools/images/build.sh pushes here at Tier C)"
  value       = { for k, r in aws_ecr_repository.pulse : k => r.repository_url }
}

output "workload_roles" {
  description = "IAM role per workload principal (EKS Pod Identity)"
  value       = module.workload_identity.role_arns
}
