output "vpc_id" {
  description = "VPC id"
  value       = aws_vpc.this.id
}

output "vpc_cidr" {
  description = "VPC CIDR block"
  value       = aws_vpc.this.cidr_block
}

output "private_subnet_ids" {
  description = "Private subnets, one per AZ (EKS nodes, MSK brokers, Aurora, ElastiCache)"
  value       = aws_subnet.private[*].id
}

output "azs" {
  description = "The three availability zones in use"
  value       = local.azs
}
