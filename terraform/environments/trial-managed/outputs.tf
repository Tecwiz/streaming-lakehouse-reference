output "tableflow_topics" {
  description = "Topics published as Iceberg tables on Confluent-managed storage."
  value       = [for t in confluent_tableflow_topic.product : t.display_name]
}
