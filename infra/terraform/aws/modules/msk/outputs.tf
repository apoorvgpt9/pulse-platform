output "cluster_arn" {
  description = "MSK cluster ARN (IAM policies derive topic, group and transactional-id ARNs from it)"
  value       = aws_msk_cluster.this.arn
}

output "bootstrap_brokers_sasl_iam" {
  description = "Bootstrap string for SASL/IAM clients (port 9098)"
  value       = aws_msk_cluster.this.bootstrap_brokers_sasl_iam
}
