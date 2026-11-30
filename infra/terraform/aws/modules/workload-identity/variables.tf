variable "name" {
  description = "Name prefix of the IAM roles"
  type        = string
}

variable "cluster_name" {
  description = "EKS cluster whose service accounts assume the roles"
  type        = string
}

variable "msk_cluster_arn" {
  description = "MSK cluster ARN; topic, group and transactional-id ARNs are derived from it"
  type        = string
}

variable "acls" {
  description = "The `users` map of config/acls.yaml (yamldecode), the single source of stream permissions"
  type = map(object({
    read                      = optional(list(string), [])
    write                     = optional(list(string), [])
    groups                    = optional(list(string), [])
    group_prefixes            = optional(list(string), [])
    describe_groups           = optional(list(string), [])
    transactional_id_prefixes = optional(list(string), [])
  }))
}

variable "exclude" {
  description = "Principals of config/acls.yaml that get no role here (test-only ones such as `harness`)"
  type        = list(string)
  default     = ["harness"]
}

variable "extra" {
  description = "Further IAM statements per principal (lake, Aurora and ElastiCache IAM auth, secrets); principals only named here get a role too"
  type = map(list(object({
    sid       = string
    actions   = list(string)
    resources = list(string)
  })))
  default = {}
}

variable "service_accounts" {
  description = "Kubernetes service account per principal, where it differs from the principal's name"
  type        = map(string)
  default     = {}
}

variable "namespaces" {
  description = "Namespace per principal, where it is not `pulse`"
  type        = map(string)
  default     = {}
}
