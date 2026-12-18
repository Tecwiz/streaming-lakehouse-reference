output "resource_group" {
  description = "Resource group that holds everything. Deleting it removes the whole Azure side."
  value       = azurerm_resource_group.this.name
}

output "eventhubs_namespace" {
  description = "Event Hubs namespace name. The Kafka bootstrap server is <namespace>.servicebus.windows.net:9093."
  value       = azurerm_eventhub_namespace.this.name
}

output "kafka_bootstrap_server" {
  description = "Kafka bootstrap server for producers."
  value       = "${azurerm_eventhub_namespace.this.name}.servicebus.windows.net:9093"
}

output "topic" {
  description = "Event hub name, used as the Kafka topic."
  value       = azurerm_eventhub.orders.name
}

output "fabric_consumer_group" {
  description = "Consumer group to choose in the Eventstream source."
  value       = azurerm_eventhub_consumer_group.fabric.name
}

output "fabric_listen_rule" {
  description = "Shared access policy name to enter in the Fabric connection. The key itself is not an output."
  value       = azurerm_eventhub_authorization_rule.fabric_listen.name
}
