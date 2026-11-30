# Amazon MSK for one PULSE region (Tier C): the Kafka of Tiers A and B, three brokers in three AZs.
# Clients authenticate with IAM (SASL/IAM over TLS, port 9098) instead of Tier B's mTLS KafkaUsers; the IAM
# policies are generated from config/acls.yaml by the workload-identity module, so one file still defines who
# may read and write what (ADR 0020). Topics come from config/topics.yaml (`pulse topics apply`), never from
# auto-creation.

terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = { source = "hashicorp/aws", version = ">= 6.0" }
  }
}

resource "aws_security_group" "msk" {
  name        = "${var.name}-msk"
  description = "MSK brokers: SASL/IAM over TLS from the EKS nodes only"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "iam_tls_from_nodes" {
  security_group_id            = aws_security_group.msk.id
  description                  = "Kafka SASL/IAM (TLS) from EKS nodes"
  ip_protocol                  = "tcp"
  from_port                    = 9098
  to_port                      = 9098
  referenced_security_group_id = var.client_security_group_id
}

resource "aws_msk_configuration" "this" {
  name           = "${var.name}-pulse"
  kafka_versions = [var.kafka_version]
  description    = "PULSE broker defaults (mirrors infra/strimzi/kafka.yaml)"
  # transactions (effectively once, ADR 0008) need the transaction log replicated like any other topic
  server_properties = <<-EOT
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    unclean.leader.election.enable=false
    transaction.state.log.replication.factor=3
    transaction.state.log.min.isr=2
    offsets.topic.replication.factor=3
    num.partitions=6
    log.retention.hours=168
    message.max.bytes=1048588
  EOT
}

resource "aws_cloudwatch_log_group" "broker" {
  name              = "/pulse/${var.name}/msk-broker"
  retention_in_days = var.log_retention_days
  kms_key_id        = var.kms_key_arn
}

resource "aws_msk_cluster" "this" {
  cluster_name           = var.name
  kafka_version          = var.kafka_version
  number_of_broker_nodes = 3
  enhanced_monitoring    = "PER_TOPIC_PER_PARTITION"

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = var.subnet_ids
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = var.broker_volume_gb
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.this.arn
    revision = aws_msk_configuration.this.latest_revision
  }

  client_authentication {
    unauthenticated = false
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = var.kms_key_arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  open_monitoring {
    prometheus {
      jmx_exporter {
        enabled_in_broker = true
      }
      node_exporter {
        enabled_in_broker = true
      }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.broker.name
      }
    }
  }
}

# storage grows on its own before a broker fills up (a full broker is an outage, not a slowdown)
resource "aws_appautoscaling_target" "storage" {
  max_capacity       = var.broker_volume_max_gb
  min_capacity       = 1
  resource_id        = aws_msk_cluster.this.arn
  scalable_dimension = "kafka:broker-storage:VolumeSize"
  service_namespace  = "kafka"
}

resource "aws_appautoscaling_policy" "storage" {
  name               = "${var.name}-broker-storage"
  policy_type        = "TargetTrackingScaling"
  resource_id        = aws_appautoscaling_target.storage.resource_id
  scalable_dimension = aws_appautoscaling_target.storage.scalable_dimension
  service_namespace  = aws_appautoscaling_target.storage.service_namespace

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = "KafkaBrokerStorageUtilization"
    }
    target_value = 60
  }
}
