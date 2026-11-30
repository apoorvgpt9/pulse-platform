# Workload identity for the PULSE services on EKS (Tier C): one IAM role per principal, bound to its Kubernetes
# service account through EKS Pod Identity. No static AWS keys exist anywhere.
#
# Kafka permissions are GENERATED from config/acls.yaml, the file that also renders the Tier B Strimzi KafkaUsers
# (tools/gen_strimzi.py): read -> DescribeTopic+ReadData, write -> DescribeTopic+WriteData, groups ->
# DescribeGroup+AlterGroup, transactional_id_prefixes -> Describe/AlterTransactionalId. One source of truth for
# who may read and write which stream, at every tier (ADR 0020). Non-Kafka permissions (lake, Aurora IAM auth,
# ElastiCache IAM auth, Secrets Manager) come in through var.extra.

terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = { source = "hashicorp/aws", version = ">= 6.0" }
  }
}

locals {
  kafka_users = { for name, u in var.acls : name => u if !contains(var.exclude, name) }
  principals  = setunion(keys(local.kafka_users), keys(var.extra))
  topic_arn   = replace(var.msk_cluster_arn, ":cluster/", ":topic/")
  group_arn   = replace(var.msk_cluster_arn, ":cluster/", ":group/")
  txn_arn     = replace(var.msk_cluster_arn, ":cluster/", ":transactional-id/")
  empty_user = {
    read = [], write = [], groups = [], group_prefixes = [], describe_groups = [], transactional_id_prefixes = []
  }
}

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "Service"
      identifiers = ["pods.eks.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "this" {
  for_each = local.principals

  dynamic "statement" {
    for_each = contains(keys(local.kafka_users), each.key) ? [1] : []
    content {
      sid       = "KafkaConnect"
      actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster", "kafka-cluster:WriteDataIdempotently"]
      resources = [var.msk_cluster_arn]
    }
  }

  dynamic "statement" {
    for_each = length(lookup(local.kafka_users, each.key, local.empty_user).read) > 0 ? [1] : []
    content {
      sid       = "KafkaRead"
      actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:ReadData"]
      resources = [for t in local.kafka_users[each.key].read : "${local.topic_arn}/${t}"]
    }
  }

  dynamic "statement" {
    for_each = length(lookup(local.kafka_users, each.key, local.empty_user).write) > 0 ? [1] : []
    content {
      sid       = "KafkaWrite"
      actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:WriteData"]
      resources = [for t in local.kafka_users[each.key].write : "${local.topic_arn}/${t}"]
    }
  }

  dynamic "statement" {
    for_each = length(concat(lookup(local.kafka_users, each.key, local.empty_user).groups,
    lookup(local.kafka_users, each.key, local.empty_user).group_prefixes)) > 0 ? [1] : []
    content {
      sid     = "KafkaGroups"
      actions = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
      resources = concat(
        [for g in local.kafka_users[each.key].groups : "${local.group_arn}/${g}"],
        [for g in local.kafka_users[each.key].group_prefixes : "${local.group_arn}/${g}*"],
      )
    }
  }

  dynamic "statement" {
    for_each = length(lookup(local.kafka_users, each.key, local.empty_user).describe_groups) > 0 ? [1] : []
    content {
      sid       = "KafkaDescribeGroups"
      actions   = ["kafka-cluster:DescribeGroup"]
      resources = [for g in local.kafka_users[each.key].describe_groups : "${local.group_arn}/${g}"]
    }
  }

  dynamic "statement" {
    for_each = length(lookup(local.kafka_users, each.key, local.empty_user).transactional_id_prefixes) > 0 ? [1] : []
    content {
      sid       = "KafkaTransactions"
      actions   = ["kafka-cluster:DescribeTransactionalId", "kafka-cluster:AlterTransactionalId"]
      resources = [for p in local.kafka_users[each.key].transactional_id_prefixes : "${local.txn_arn}/${p}*"]
    }
  }

  dynamic "statement" {
    for_each = lookup(var.extra, each.key, [])
    content {
      sid       = statement.value.sid
      actions   = statement.value.actions
      resources = statement.value.resources
    }
  }
}

resource "aws_iam_role" "this" {
  for_each           = local.principals
  name               = "${var.name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy" "this" {
  for_each = local.principals
  name     = "pulse-${each.key}"
  role     = aws_iam_role.this[each.key].id
  policy   = data.aws_iam_policy_document.this[each.key].json
}

resource "aws_eks_pod_identity_association" "this" {
  for_each        = local.principals
  cluster_name    = var.cluster_name
  namespace       = lookup(var.namespaces, each.key, "pulse")
  service_account = lookup(var.service_accounts, each.key, each.key)
  role_arn        = aws_iam_role.this[each.key].arn
}
