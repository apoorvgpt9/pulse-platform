output "aurora_endpoint" {
  description = "Aurora writer endpoint"
  value       = aws_rds_cluster.this.endpoint
}

output "aurora_cluster_resource_id" {
  description = "Aurora cluster resource id (IAM database authentication ARNs use it)"
  value       = aws_rds_cluster.this.cluster_resource_id
}

output "aurora_master_secret_arn" {
  description = "Secrets Manager secret RDS manages for the master user (External Secrets reads it)"
  value       = aws_rds_cluster.this.master_user_secret[0].secret_arn
}

output "valkey_endpoint" {
  description = "Valkey primary endpoint (TLS)"
  value       = aws_elasticache_replication_group.this.primary_endpoint_address
}

output "valkey_replication_group_id" {
  description = "Replication group id (IAM elasticache:Connect ARNs use it)"
  value       = aws_elasticache_replication_group.this.id
}

output "valkey_features_user_id" {
  description = "ElastiCache IAM user of the feature store clients"
  value       = aws_elasticache_user.features.user_id
}
