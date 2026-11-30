output "cluster_name" {
  description = "EKS cluster name"
  value       = aws_eks_cluster.this.name
}

output "cluster_endpoint" {
  description = "Private API endpoint"
  value       = aws_eks_cluster.this.endpoint
}

output "node_security_group_id" {
  description = "The cluster security group EKS attaches to managed nodes (source for data-store ingress rules)"
  value       = aws_eks_cluster.this.vpc_config[0].cluster_security_group_id
}
