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
