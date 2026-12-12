# Shared, once-per-environment set-up for publishing Kafka topics as Iceberg tables.
# Creates: KMS key, S3 bucket, Glue database, the IAM role Confluent assumes, the
# Confluent provider and catalog integrations, and (optionally) the read-only role Snowflake assumes.

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  account_id         = data.aws_caller_identity.current.account_id
  partition          = data.aws_partition.current.partition
  bucket_name        = "${var.name_prefix}-iceberg-${local.account_id}"
  confluent_role     = "${var.name_prefix}-confluent-tableflow"
  confluent_role_arn = "arn:${local.partition}:iam::${local.account_id}:role/${local.confluent_role}"
  glue_db_arn        = "arn:${local.partition}:glue:${var.aws_region}:${local.account_id}:database/${var.glue_database_name}"
  glue_tables_arn    = "arn:${local.partition}:glue:${var.aws_region}:${local.account_id}:table/${var.glue_database_name}/*"
  glue_catalog_arn   = "arn:${local.partition}:glue:${var.aws_region}:${local.account_id}:catalog"
}

# ---------------------------------------------------------------- encryption and storage

# The key policy gives the account control of the key and leaves use of it to IAM policies,
# so only the Confluent and Snowflake roles below (which are granted kms actions) can use it.
data "aws_iam_policy_document" "kms" {
  # In a key policy, Resource "*" means this key only, and account-root kms:* is the AWS default
  # that hands control to IAM. These generic IAM checks do not apply to key policies.
  #checkov:skip=CKV_AWS_111:Key policy; resource is the key itself
  #checkov:skip=CKV_AWS_356:Key policy; "*" means this key only
  #checkov:skip=CKV_AWS_109:Key policy; delegates to IAM, the AWS default
  statement {
    sid       = "AccountAdministersKeyThroughIam"
    actions   = ["kms:*"]
    resources = ["*"]
    principals {
      type        = "AWS"
      identifiers = ["arn:${local.partition}:iam::${local.account_id}:root"]
    }
  }
}

resource "aws_kms_key" "iceberg" {
  description             = "Encrypts Iceberg data written by Tableflow (${var.name_prefix})"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = data.aws_iam_policy_document.kms.json
  tags                    = var.tags
}

resource "aws_kms_alias" "iceberg" {
  name          = "alias/${var.name_prefix}-iceberg"
  target_key_id = aws_kms_key.iceberg.key_id
}

resource "aws_s3_bucket" "iceberg" {
  # Decisions behind these skips are in docs/adr/0006-bucket-protection.md.
  #checkov:skip=CKV_AWS_21:Iceberg keeps its own snapshots; S3 versioning would retain every file Tableflow compacts away (ADR 0006)
  #checkov:skip=CKV_AWS_144:Tables are derived from Kafka; recovery is by rematerialising within topic retention, not replication (ADR 0006)
  #checkov:skip=CKV2_AWS_62:No consumer needs S3 events; Snowflake refreshes through the catalog (ADR 0006)
  #checkov:skip=CKV_AWS_18:Access logging is optional through var.access_log_bucket; the log bucket is organisation-owned (ADR 0006)
  bucket        = local.bucket_name
  force_destroy = var.force_destroy_bucket
  tags          = var.tags
}

resource "aws_s3_bucket_logging" "iceberg" {
  count         = var.access_log_bucket == null ? 0 : 1
  bucket        = aws_s3_bucket.iceberg.id
  target_bucket = var.access_log_bucket
  target_prefix = "s3-access/${local.bucket_name}/"
}

resource "aws_s3_bucket_lifecycle_configuration" "iceberg" {
  bucket = aws_s3_bucket.iceberg.id
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

resource "aws_s3_bucket_ownership_controls" "iceberg" {
  bucket = aws_s3_bucket.iceberg.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "iceberg" {
  bucket                  = aws_s3_bucket.iceberg.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "iceberg" {
  bucket = aws_s3_bucket.iceberg.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.iceberg.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_glue_catalog_database" "iceberg" {
  name        = var.glue_database_name
  description = "Iceberg tables published by Confluent Tableflow (${var.name_prefix}). Read-only for consumers."
}

# ---------------------------------------------------------------- Confluent side

# The provider integration needs the ARN of the role Confluent will assume. The role's trust
# policy needs values Confluent returns (its IAM role and an external ID), so the ARN is built
# from a known name first and the role is created afterwards with the returned values.
resource "confluent_provider_integration" "this" {
  display_name = "${var.name_prefix}-tableflow"
  environment {
    id = var.confluent_environment_id
  }
  aws {
    customer_role_arn = local.confluent_role_arn
  }
}

data "aws_iam_policy_document" "confluent_trust" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "AWS"
      identifiers = [confluent_provider_integration.this.aws[0].iam_role_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [confluent_provider_integration.this.aws[0].external_id]
    }
  }
}

resource "aws_iam_role" "confluent" {
  name               = local.confluent_role
  assume_role_policy = data.aws_iam_policy_document.confluent_trust.json
  tags               = var.tags
}

data "aws_iam_policy_document" "confluent_access" {
  statement {
    sid       = "BucketList"
    actions   = ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.iceberg.arn]
  }
  statement {
    sid = "ObjectReadWrite"
    actions = [
      "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
      "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.iceberg.arn}/*"]
  }
  statement {
    sid       = "Encryption"
    actions   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
    resources = [aws_kms_key.iceberg.arn]
  }
  statement {
    sid = "GlueCatalogSync"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases",
      "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
    ]
    resources = [local.glue_catalog_arn, local.glue_db_arn, local.glue_tables_arn]
  }
}

resource "aws_iam_role_policy" "confluent" {
  name   = "tableflow-storage-and-catalog"
  role   = aws_iam_role.confluent.id
  policy = data.aws_iam_policy_document.confluent_access.json
}

resource "confluent_catalog_integration" "glue" {
  display_name = "${var.name_prefix}-glue"
  environment {
    id = var.confluent_environment_id
  }
  kafka_cluster {
    id = var.kafka_cluster_id
  }
  aws_glue {
    provider_integration_id = confluent_provider_integration.this.id
    custom_database         = aws_glue_catalog_database.iceberg.name
  }

  depends_on = [aws_iam_role_policy.confluent]
}

# ---------------------------------------------------------------- Snowflake read-only role
# Created once Snowflake has issued its IAM user and external IDs (see docs/runbooks/setup-order.md).

data "aws_iam_policy_document" "snowflake_trust" {
  count = var.snowflake_iam_user_arn == null ? 0 : 1
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = [var.snowflake_iam_user_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = var.snowflake_external_ids
    }
  }
}

resource "aws_iam_role" "snowflake_read" {
  count              = var.snowflake_iam_user_arn == null ? 0 : 1
  name               = "${var.name_prefix}-snowflake-read"
  assume_role_policy = data.aws_iam_policy_document.snowflake_trust[0].json
  tags               = var.tags
}

data "aws_iam_policy_document" "snowflake_read" {
  statement {
    sid       = "BucketList"
    actions   = ["s3:GetBucketLocation", "s3:ListBucket"]
    resources = [aws_s3_bucket.iceberg.arn]
  }
  statement {
    sid       = "ObjectRead"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.iceberg.arn}/*"]
  }
  statement {
    sid       = "Decrypt"
    actions   = ["kms:Decrypt", "kms:DescribeKey"]
    resources = [aws_kms_key.iceberg.arn]
  }
  statement {
    sid       = "GlueRead"
    actions   = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables"]
    resources = [local.glue_catalog_arn, local.glue_db_arn, local.glue_tables_arn]
  }
}

resource "aws_iam_role_policy" "snowflake_read" {
  count  = var.snowflake_iam_user_arn == null ? 0 : 1
  name   = "iceberg-read-only"
  role   = aws_iam_role.snowflake_read[0].id
  policy = data.aws_iam_policy_document.snowflake_read.json
}
