terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.40"
    }
    confluent = {
      source  = "confluentinc/confluent"
      version = ">= 2.25"
    }
  }
  # Configure a remote backend (for example S3 with locking) before using this beyond a sandbox.
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = local.tags
  }
}

# Credentials come from environment variables so they never sit in tfvars or state inputs:
# CONFLUENT_CLOUD_API_KEY, CONFLUENT_CLOUD_API_SECRET, TABLEFLOW_API_KEY, TABLEFLOW_API_SECRET.
provider "confluent" {}

locals {
  tags = {
    project     = "streaming-lakehouse-reference"
    environment = "dev"
    managed_by  = "terraform"
  }
  manifest = yamldecode(file("${path.module}/products.yaml"))
  products = { for p in local.manifest.products : p.name => p }
}

module "shared" {
  source = "../../modules/shared_environment"

  name_prefix              = var.name_prefix
  aws_region               = var.aws_region
  confluent_environment_id = var.confluent_environment_id
  kafka_cluster_id         = var.kafka_cluster_id
  glue_database_name       = var.glue_database_name
  snowflake_iam_user_arn   = var.snowflake_iam_user_arn
  snowflake_external_ids   = var.snowflake_external_ids
  force_destroy_bucket     = var.force_destroy_bucket
  tags                     = local.tags
}

module "product" {
  source   = "../../modules/tableflow_topic"
  for_each = local.products

  topic_name               = each.value.topic
  error_mode               = try(each.value.error_mode, "SUSPEND")
  confluent_environment_id = var.confluent_environment_id
  kafka_cluster_id         = var.kafka_cluster_id
  bucket_name              = module.shared.bucket_name
  provider_integration_id  = module.shared.provider_integration_id

  depends_on = [module.shared]
}
