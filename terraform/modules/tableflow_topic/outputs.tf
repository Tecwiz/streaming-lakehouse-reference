output "table_name" {
  description = "Name of the Tableflow topic (and of the Iceberg table it publishes)."
  value       = confluent_tableflow_topic.this.display_name
}
