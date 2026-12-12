variable "topic_name" {
  description = "Kafka topic to publish as an Iceberg table."
  type        = string
}

variable "confluent_environment_id" {
  description = "Confluent Cloud environment ID."
  type        = string
}

variable "kafka_cluster_id" {
  description = "Confluent Kafka cluster ID."
  type        = string
}

variable "bucket_name" {
  description = "Shared S3 bucket from the shared_environment module."
  type        = string
}

variable "provider_integration_id" {
  description = "Provider integration from the shared_environment module."
  type        = string
}

variable "error_mode" {
  description = "What Tableflow does with a record it cannot write: SUSPEND (default), SKIP or LOG."
  type        = string
  default     = "SUSPEND"
  validation {
    condition     = contains(["SUSPEND", "SKIP", "LOG"], var.error_mode)
    error_message = "error_mode must be SUSPEND, SKIP or LOG."
  }
}
