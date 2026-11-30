# The `national` profile (config/rates/national.yaml: 20,000 hospitals, ~400k pre-auths and ~40M stay events a
# day; never executed). Sizing rationale and the dated price estimate: docs/learn/19-performance-and-capacity.md
# and docs/_generated/cost/. The admin role is an example ARN (AWS documentation account id): this is never applied.
region         = "ap-south-1"
environment    = "national"
admin_role_arn = "arn:aws:iam::123456789012:role/pulse-platform-admin"

node_groups = {
  stream = { # Flink TaskManagers (temporal join, features, SLA timers, Iceberg sink)
    instance_types = ["m7g.2xlarge"]
    capacity_type  = "ON_DEMAND"
    min_size       = 3
    desired_size   = 3
    max_size       = 9
    dedicated      = true
  }
  services = { # decision service (KEDA scales it on lag), review API, operators, catalog, registry
    instance_types = ["m7g.xlarge"]
    capacity_type  = "ON_DEMAND"
    min_size       = 3
    desired_size   = 3
    max_size       = 9
    dedicated      = false
  }
}

msk_broker_instance_type = "kafka.m7g.large"
msk_broker_volume_gb     = 1000
aurora_instance_class    = "db.r7g.large"
valkey_node_type         = "cache.r7g.large"
