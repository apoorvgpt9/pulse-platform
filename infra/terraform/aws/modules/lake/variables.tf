variable "name" {
  description = "Name prefix (the bucket name adds the account id, so it is globally unique)"
  type        = string
}

variable "kms_key_arn" {
  description = "KMS key for the lake bucket"
  type        = string
}

variable "noncurrent_retention_days" {
  description = "Days a replaced or deleted object version is kept (the undo window after snapshot expiry)"
  type        = number
  default     = 14
}
