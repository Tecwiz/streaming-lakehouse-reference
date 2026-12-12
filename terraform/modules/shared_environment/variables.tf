variable "name_prefix" {
  description = "Short prefix for every resource name, e.g. \"lakehouse-dev\"."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9-]{3,30}$", var.name_prefix))
    error_message = "Use 3-30 lower-case letters, digits or hyphens."
  }
}

variable "aws_region" {
  description = "AWS region of the bucket. Must match the Kafka cluster's region."
  type        = string
}

variable "confluent_environment_id" {
  description = "Confluent Cloud environment ID (env-...)."
  type        = string
}

variable "kafka_cluster_id" {
  description = "Confluent Kafka cluster ID (lkc-...)."
  type        = string
}

variable "glue_database_name" {
  description = "Glue database that Tableflow publishes tables into."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9_]{1,64}$", var.glue_database_name))
    error_message = "Use lower-case letters, digits and underscores only."
  }
}

variable "snowflake_iam_user_arn" {
  description = "IAM user ARN that Snowflake reports in DESC EXTERNAL VOLUME / DESC CATALOG INTEGRATION. Leave null on the first apply."
  type        = string
  default     = null
}

variable "snowflake_external_ids" {
  description = "External IDs Snowflake reports for the external volume and the catalog integration."
  type        = list(string)
  default     = []
}

variable "access_log_bucket" {
  description = "Existing bucket for S3 server access logs. Null switches logging off (sandboxes)."
  type        = string
  default     = null
}

variable "force_destroy_bucket" {
  description = "Allow terraform destroy to delete a non-empty bucket. Only for throwaway sandboxes."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags applied to AWS resources."
  type        = map(string)
  default     = {}
}
