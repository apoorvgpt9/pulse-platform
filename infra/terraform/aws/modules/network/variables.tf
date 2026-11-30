variable "name" {
  description = "Name prefix for the region's network resources"
  type        = string
}

variable "cidr" {
  description = "VPC CIDR block (a /16: three private /19s and three public /24s are carved from it)"
  type        = string
}

variable "nat_gateways" {
  description = "NAT gateways: 3 (one per AZ, no cross-AZ dependency) for national, 1 to save cost in a test account"
  type        = number
  default     = 3

  validation {
    condition     = contains([1, 3], var.nat_gateways)
    error_message = "nat_gateways must be 1 or 3."
  }
}

variable "kms_key_arn" {
  description = "KMS key that encrypts the flow-log group"
  type        = string
}

variable "log_retention_days" {
  description = "Retention of VPC flow logs in CloudWatch"
  type        = number
  default     = 90
}
