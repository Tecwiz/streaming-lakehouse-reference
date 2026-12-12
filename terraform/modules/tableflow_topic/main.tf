# Switches Tableflow on for one Kafka topic, writing Iceberg tables to the shared bucket.

resource "confluent_tableflow_topic" "this" {
  display_name  = var.topic_name
  table_formats = ["ICEBERG"]

  environment {
    id = var.confluent_environment_id
  }
  kafka_cluster {
    id = var.kafka_cluster_id
  }

  byob_aws {
    bucket_name             = var.bucket_name
    provider_integration_id = var.provider_integration_id
  }

  # SUSPEND stops the table on a bad record so nothing is silently dropped;
  # see docs/runbooks/suspended-table-recovery.md. SKIP drops the record instead.
  error_handling {
    mode = var.error_mode
  }
}
