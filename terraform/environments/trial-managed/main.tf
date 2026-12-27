# Trial environment on Confluent-managed storage: Tableflow writes the Iceberg tables to storage that
# Confluent runs, so no AWS account is needed. Engines read them through Tableflow's Iceberg REST
# catalog with credentials it vends (ADR 0009). Snowflake cannot read this storage; the dev
# environment (your own S3 bucket and Glue) is the route for Snowflake.

terraform {
  required_version = ">= 1.6"
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = ">= 2.25"
    }
  }
}

# Credentials come from environment variables so they never sit in tfvars or state inputs:
# CONFLUENT_CLOUD_API_KEY, CONFLUENT_CLOUD_API_SECRET, TABLEFLOW_API_KEY, TABLEFLOW_API_SECRET.
provider "confluent" {}

locals {
  # Same manifest as the dev environment: onboarding a product is still one entry.
  manifest = yamldecode(file("${path.module}/../dev/products.yaml"))
  products = { for p in local.manifest.products : p.name => p }
}

resource "confluent_tableflow_topic" "product" {
  for_each = local.products

  display_name  = each.value.topic
  table_formats = ["ICEBERG"]

  environment {
    id = var.confluent_environment_id
  }
  kafka_cluster {
    id = var.kafka_cluster_id
  }

  managed_storage {}

  # SUSPEND stops the table on a bad record so nothing is silently dropped;
  # see docs/runbooks/suspended-table-recovery.md.
  error_handling {
    mode = try(each.value.error_mode, "SUSPEND")
  }
}
