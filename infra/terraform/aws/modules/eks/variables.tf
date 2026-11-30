variable "name" {
  description = "Cluster name"
  type        = string
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version; use the newest in EKS standard support when applying (kind runs 1.37)"
  type        = string
}

variable "vpc_id" {
  description = "VPC of the cluster"
  type        = string
}

variable "vpc_cidr" {
  description = "VPC CIDR (the only source allowed to reach the private API endpoint)"
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for the control-plane ENIs and the nodes"
  type        = list(string)
}

variable "kms_key_arn" {
  description = "KMS key for Kubernetes secrets envelope encryption and the log group"
  type        = string
}

variable "admin_role_arn" {
  description = "IAM role granted cluster-admin through an EKS access entry (break-glass and Argo CD bootstrap)"
  type        = string
}

variable "log_retention_days" {
  description = "Retention of control-plane logs"
  type        = number
  default     = 90
}

variable "node_groups" {
  description = "Managed node groups by workload class"
  type = map(object({
    instance_types = list(string)
    capacity_type  = string
    min_size       = number
    desired_size   = number
    max_size       = number
    dedicated      = bool
  }))
}
