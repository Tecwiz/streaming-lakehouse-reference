output "bucket_name" {
  description = "S3 bucket holding the Iceberg tables."
  value       = aws_s3_bucket.iceberg.bucket
}

output "kms_key_arn" {
  description = "KMS key encrypting the bucket."
  value       = aws_kms_key.iceberg.arn
}

output "glue_database_name" {
  description = "Glue database Tableflow publishes into."
  value       = aws_glue_catalog_database.iceberg.name
}

output "provider_integration_id" {
  description = "Confluent provider integration used by every Tableflow topic in this environment."
  value       = confluent_provider_integration.this.id
}

output "catalog_integration_id" {
  description = "Confluent catalog integration publishing to Glue."
  value       = confluent_catalog_integration.glue.id
}

output "snowflake_read_role_arn" {
  description = "Role ARN to put in the Snowflake external volume and catalog integration."
  value       = try(aws_iam_role.snowflake_read[0].arn, null)
}

output "snowflake_read_role_arn_planned" {
  description = "The ARN the Snowflake role will have, for use in Snowflake before the role exists."
  value       = "arn:${local.partition}:iam::${local.account_id}:role/${var.name_prefix}-snowflake-read"
}

output "aws_account_id" {
  description = "AWS account ID that holds the bucket and Glue catalog."
  value       = local.account_id
}
