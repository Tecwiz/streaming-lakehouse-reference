output "bucket_name" {
  value = module.shared.bucket_name
}

output "glue_database_name" {
  value = module.shared.glue_database_name
}

output "snowflake_read_role_arn" {
  value = coalesce(module.shared.snowflake_read_role_arn, module.shared.snowflake_read_role_arn_planned)
}

output "tables" {
  description = "Topics published through Tableflow in this environment."
  value       = { for k, m in module.product : k => m.table_name }
}

output "kms_key_arn" {
  description = "KMS key for the Snowflake external volume (snowflake/02)."
  value       = module.shared.kms_key_arn
}

output "aws_account_id" {
  description = "AWS account that holds the Glue catalog (snowflake/03 GLUE_CATALOG_ID)."
  value       = module.shared.aws_account_id
}

output "aws_region" {
  description = "Region of the bucket and Glue catalog (snowflake/03 GLUE_REGION)."
  value       = var.aws_region
}
