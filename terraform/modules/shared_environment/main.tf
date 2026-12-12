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

resource "aws_kms_key" "iceberg" {
  description             = "Encrypts Iceberg data written by Tableflow (${var.name_prefix})"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  tags                    = var.tags
}

resource "aws_kms_alias" "iceberg" {
  name          = "alias/${var.name_prefix}-iceberg"
  target_key_id = aws_kms_key.iceberg.key_id
}

resource "aws_s3_bucket" "iceberg" {
  bucket        = local.bucket_name
  force_destroy = var.force_destroy_bucket
  tags          = var.tags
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
