variable "region" {
  description = "AWS region of this PULSE deployment (the DR region is a second state with its own tfvars)"
  type        = string
  default     = "ap-south-1"
}

variable "environment" {
  description = "Environment name, part of every resource name"
  type        = string
  default     = "national"
}

variable "vpc_cidr" {
  description = "VPC CIDR (/16)"
  type        = string
  default     = "10.40.0.0/16"
}

variable "nat_gateways" {
  description = "1 (test account) or 3 (one per AZ)"
  type        = number
  default     = 3
}

variable "admin_role_arn" {
  description = "IAM role with cluster-admin on EKS (break-glass, Argo CD bootstrap)"
  type        = string
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version"
  type        = string
  default     = "1.36"
}

variable "node_groups" {
  description = "EKS managed node groups by workload class"
  type = map(object({
    instance_types = list(string)
    capacity_type  = string
    min_size       = number
    desired_size   = number
    max_size       = number
    dedicated      = bool
  }))
}

variable "kafka_version" {
  description = "MSK Kafka version"
  type        = string
  default     = "4.1.x.kraft"
}

variable "msk_broker_instance_type" {
  description = "MSK broker instance type"
  type        = string
  default     = "kafka.m7g.large"
}

variable "msk_broker_volume_gb" {
  description = "Initial EBS GiB per broker"
  type        = number
  default     = 1000
}

variable "msk_broker_volume_max_gb" {
  description = "Storage auto-scaling ceiling, GiB per broker"
  type        = number
  default     = 4000
}

variable "aurora_engine_version" {
  description = "Aurora PostgreSQL 16 minor version"
  type        = string
  default     = "16.9"
}

variable "aurora_instance_class" {
  description = "Aurora instance class"
  type        = string
  default     = "db.r7g.large"
}

variable "valkey_engine_version" {
  description = "ElastiCache for Valkey engine version"
  type        = string
  default     = "8.1"
}

variable "valkey_node_type" {
  description = "ElastiCache node type"
  type        = string
  default     = "cache.r7g.large"
}
