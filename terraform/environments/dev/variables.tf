variable "name_prefix" {
  description = "Prefix for resource names."
  type        = string
  default     = "lakehouse-dev"
}

variable "aws_region" {
  description = "AWS region. Must match the Kafka cluster's region."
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
  description = "Glue database for the published tables."
  type        = string
  default     = "lakehouse_dev"
}

variable "snowflake_iam_user_arn" {
  description = "Filled in after running snowflake/02 and 03. Leave null on the first apply."
  type        = string
  default     = null
}

variable "snowflake_external_ids" {
  description = "External IDs from DESC EXTERNAL VOLUME and DESC CATALOG INTEGRATION."
  type        = list(string)
  default     = []
}

variable "force_destroy_bucket" {
  description = "Allow destroy to empty the bucket. Sandbox only."
  type        = bool
  default     = false
}
