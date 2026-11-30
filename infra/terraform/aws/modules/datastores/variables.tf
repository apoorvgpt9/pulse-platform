variable "name" {
  description = "Name prefix"
  type        = string
}

variable "vpc_id" {
  description = "VPC of the data stores"
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets, one per AZ"
  type        = list(string)
}

variable "client_security_group_id" {
  description = "Security group of the clients (the EKS nodes)"
  type        = string
}

variable "kms_key_arn" {
  description = "KMS key for storage, snapshots, Performance Insights and the managed master secret"
  type        = string
}

variable "aurora_engine_version" {
  description = "Aurora PostgreSQL 16 minor version (Tier B runs PostgreSQL 16.15)"
  type        = string
}

variable "aurora_instance_class" {
  description = "Aurora instance class"
  type        = string
}

variable "valkey_engine_version" {
  description = "ElastiCache for Valkey engine version"
  type        = string
}

variable "valkey_node_type" {
  description = "ElastiCache node type"
  type        = string
}
