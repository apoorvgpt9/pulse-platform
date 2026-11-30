# PULSE on AWS, one region (Tier C): VALIDATED ONLY, never applied (PLAN.md Phase 15; docs/STATUS.md).
# The same platform as Tier B with managed services where AWS has them (ADR 0019, 0020; chapter 16):
#   Strimzi Kafka -> MSK (IAM auth)   CNPG -> Aurora PostgreSQL   Valkey -> ElastiCache for Valkey
#   RustFS -> S3                       kind -> EKS (Argo CD reconciles infra/gitops as at Tier B)
# Flink runs on EKS with the Flink Kubernetes Operator (the cost model also prices Managed Service for Apache
# Flink). `make iac-validate` runs fmt, validate, tflint and trivy on this tree.

provider "aws" {
  region = var.region
  default_tags {
    tags = {
      project     = "pulse"
      environment = var.environment
      managed-by  = "terraform"
      data-class  = "synthetic"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  name    = "pulse-${var.environment}"
  account = data.aws_caller_identity.current.account_id
  region  = data.aws_region.current.region
  acls    = yamldecode(file("${path.module}/../../../config/acls.yaml")).users
  db_user = "arn:aws:rds-db:${local.region}:${local.account}:dbuser:${module.datastores.aurora_cluster_resource_id}"
  valkey = [
    "arn:aws:elasticache:${local.region}:${local.account}:replicationgroup:${module.datastores.valkey_replication_group_id}",
    "arn:aws:elasticache:${local.region}:${local.account}:user:${module.datastores.valkey_features_user_id}",
  ]
  flink_state = ["${module.lake.bucket_arn}/flink/*", module.lake.bucket_arn]
}

# One customer-managed key for the region's data at rest; CloudWatch Logs may use it for the log groups.
data "aws_iam_policy_document" "kms" {
  statement {
    sid       = "AccountAdministers"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${local.account}:root"]
    }
  }

  statement {
    sid       = "CloudWatchLogs"
    actions   = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
    resources = ["*"]
    principals {
      type        = "Service"
      identifiers = ["logs.${local.region}.amazonaws.com"]
    }
    condition {
      test     = "ArnLike"
      variable = "kms:EncryptionContext:aws:logs:arn"
      values   = ["arn:aws:logs:${local.region}:${local.account}:log-group:*"]
    }
  }
}

resource "aws_kms_key" "pulse" {
  description             = "PULSE ${var.environment} data at rest (${var.region})"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = data.aws_iam_policy_document.kms.json
}

resource "aws_kms_alias" "pulse" {
  name          = "alias/${local.name}"
  target_key_id = aws_kms_key.pulse.key_id
}

module "network" {
  source       = "./modules/network"
  name         = local.name
  cidr         = var.vpc_cidr
  nat_gateways = var.nat_gateways
  kms_key_arn  = aws_kms_key.pulse.arn
}

module "eks" {
  source             = "./modules/eks"
  name               = local.name
  kubernetes_version = var.kubernetes_version
  vpc_id             = module.network.vpc_id
  vpc_cidr           = module.network.vpc_cidr
  subnet_ids         = module.network.private_subnet_ids
  kms_key_arn        = aws_kms_key.pulse.arn
  admin_role_arn     = var.admin_role_arn
  node_groups        = var.node_groups
}

module "msk" {
  source                   = "./modules/msk"
  name                     = local.name
  kafka_version            = var.kafka_version
  broker_instance_type     = var.msk_broker_instance_type
  broker_volume_gb         = var.msk_broker_volume_gb
  broker_volume_max_gb     = var.msk_broker_volume_max_gb
  vpc_id                   = module.network.vpc_id
  subnet_ids               = module.network.private_subnet_ids
  client_security_group_id = module.eks.node_security_group_id
  kms_key_arn              = aws_kms_key.pulse.arn
}

module "datastores" {
  source                   = "./modules/datastores"
  name                     = local.name
  vpc_id                   = module.network.vpc_id
  subnet_ids               = module.network.private_subnet_ids
  client_security_group_id = module.eks.node_security_group_id
  kms_key_arn              = aws_kms_key.pulse.arn
  aurora_engine_version    = var.aurora_engine_version
  aurora_instance_class    = var.aurora_instance_class
  valkey_engine_version    = var.valkey_engine_version
  valkey_node_type         = var.valkey_node_type
}

module "lake" {
  source      = "./modules/lake"
  name        = local.name
  kms_key_arn = aws_kms_key.pulse.arn
}

resource "aws_ecr_repository" "pulse" {
  for_each             = toset(["services", "flink", "connect"]) # tools/images/build.sh builds these three
  name                 = "pulse/${each.value}"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration {
    scan_on_push = true
  }
  encryption_configuration {
    encryption_type = "KMS"
    kms_key         = aws_kms_key.pulse.arn
  }
}

module "workload_identity" {
  source          = "./modules/workload-identity"
  name            = local.name
  cluster_name    = module.eks.cluster_name
  msk_cluster_arn = module.msk.cluster_arn
  acls            = local.acls
  service_accounts = {
    generator = "integration-hub" # in production the hospital/SIU/network-team integration hub produces
    debezium  = "pulse-connect"   # the service account Strimzi gives the KafkaConnect "pulse" pods
  }
  namespaces = { external-secrets = "external-secrets" }
  extra = {
    # every Flink job checkpoints to the lake bucket's flink/ prefix (Tier B: a PVC)
    flink-temporal = [{ sid = "FlinkState", actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"], resources = local.flink_state }]
    flink-sla      = [{ sid = "FlinkState", actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"], resources = local.flink_state }]
    flink-iceberg  = [{ sid = "FlinkState", actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"], resources = local.flink_state }]
    flink-features = [
      { sid = "FlinkState", actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"], resources = local.flink_state },
      { sid = "OnlineFeatures", actions = ["elasticache:Connect"], resources = local.valkey },
    ]
    decision-service = [
      { sid = "OnlineFeatures", actions = ["elasticache:Connect"], resources = local.valkey },
      { sid = "Decisions", actions = ["rds-db:connect"], resources = ["${local.db_user}/pulse_app"] },
    ]
    review-api        = [{ sid = "ReviewQueue", actions = ["rds-db:connect"], resources = ["${local.db_user}/pulse_app"] }]
    outbox-relay      = [{ sid = "Outbox", actions = ["rds-db:connect"], resources = ["${local.db_user}/pulse_app"] }]
    hospital-notifier = [{ sid = "Inbox", actions = ["rds-db:connect"], resources = ["${local.db_user}/pulse_app"] }]
    # the catalog signs S3 requests for its clients (remote signing), so only Lakekeeper touches the tables
    lakekeeper = [{
      sid       = "Warehouse"
      actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"]
      resources = [module.lake.bucket_arn, "${module.lake.bucket_arn}/*"]
    }]
    external-secrets = [{
      sid       = "ReadPulseSecrets"
      actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
      resources = [module.datastores.aurora_master_secret_arn, "arn:aws:secretsmanager:${local.region}:${local.account}:secret:pulse/*"]
    }]
  }
}

# KMS use for the principals that read or write encrypted data directly
data "aws_iam_policy_document" "kms_use" {
  statement {
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.pulse.arn]
  }
}

resource "aws_iam_role_policy" "kms_use" {
  for_each = toset(["flink-temporal", "flink-features", "flink-sla", "flink-iceberg", "lakekeeper", "external-secrets"])
  name     = "pulse-kms-use"
  role     = "${local.name}-${each.value}"
  policy   = data.aws_iam_policy_document.kms_use.json
  # the role is created by the workload_identity module
  depends_on = [module.workload_identity]
}
