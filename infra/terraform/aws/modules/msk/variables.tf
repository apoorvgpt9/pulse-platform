variable "name" {
  description = "Cluster name"
  type        = string
}

variable "kafka_version" {
  description = "MSK Kafka version (MSK lags upstream: Tiers A/B run 4.3.2; use the newest 4.x KRaft MSK offers)"
  type        = string
}

variable "broker_instance_type" {
  description = "Broker instance type"
  type        = string
}

variable "broker_volume_gb" {
  description = "Initial EBS volume per broker, GiB"
  type        = number
}

variable "broker_volume_max_gb" {
  description = "Upper bound for storage auto-scaling, GiB per broker"
  type        = number
}

variable "vpc_id" {
  description = "VPC of the brokers"
  type        = string
}

variable "subnet_ids" {
  description = "Three private subnets, one per AZ"
  type        = list(string)
}

variable "client_security_group_id" {
  description = "Security group of the clients (the EKS nodes)"
  type        = string
}

variable "kms_key_arn" {
  description = "KMS key for data at rest and the broker log group"
  type        = string
}

variable "log_retention_days" {
  description = "Retention of broker logs"
  type        = number
  default     = 30
}
