# Azure side of the Azure variant: an Event Hubs namespace that Kafka clients write to, and the
# consumer group and listen-only rule that Fabric Eventstream reads with (ADR 0011 and ADR 0012).
# The Fabric items are created in the Fabric portal; see docs/runbook-real-account-azure.md.

data "azurerm_client_config" "current" {}

locals {
  name = "lhref-${var.name_suffix}"
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = var.tags
}

# Standard is the lowest tier with the Kafka endpoint. One throughput unit, no auto-inflate,
# so the hourly charge cannot grow by itself.
resource "azurerm_eventhub_namespace" "this" {
  #checkov:skip=CKV_AZURE_228:Zone redundancy is not needed for a throwaway trial namespace (ADR 0011).
  # Public network access stays on: Fabric Eventstream and the producer connect over the internet,
  # and Private Link is disabled on Fabric trial capacities. Only Entra ID and one listen-only key
  # can authenticate (ADR 0012).
  # Local (SAS) authentication stays on because Fabric Eventstream's Event Hubs source accepts only
  # a shared access key. The producer does not use keys: it signs in with Entra ID.
  name                          = "${local.name}-ehns"
  location                      = azurerm_resource_group.this.location
  resource_group_name           = azurerm_resource_group.this.name
  sku                           = "Standard"
  capacity                      = 1
  auto_inflate_enabled          = false
  minimum_tls_version           = "1.2"
  public_network_access_enabled = true
  local_authentication_enabled  = true
  tags                          = var.tags
}

resource "azurerm_eventhub" "orders" {
  name              = var.topic
  namespace_id      = azurerm_eventhub_namespace.this.id
  partition_count   = var.partition_count
  message_retention = var.retention_days
}

# Eventstream reads with its own consumer group, so other readers never move its position.
resource "azurerm_eventhub_consumer_group" "fabric" {
  name                = "fabric-eventstream"
  namespace_name      = azurerm_eventhub_namespace.this.name
  eventhub_name       = azurerm_eventhub.orders.name
  resource_group_name = azurerm_resource_group.this.name
  user_metadata       = "Read by Microsoft Fabric Eventstream"
}

# The only key in the design: listen-only, on this one event hub. You copy it into the Fabric
# connection yourself; it is never an output and never written to a file.
resource "azurerm_eventhub_authorization_rule" "fabric_listen" {
  name                = "fabric-eventstream-listen"
  namespace_name      = azurerm_eventhub_namespace.this.name
  eventhub_name       = azurerm_eventhub.orders.name
  resource_group_name = azurerm_resource_group.this.name
  listen              = true
  send                = false
  manage              = false
}

# The person who runs Terraform can send events with an Entra ID token (no key needed). Scoped to the
# namespace because Kafka clients read namespace metadata before they send; it holds one event hub.
resource "azurerm_role_assignment" "sender" {
  scope                = azurerm_eventhub_namespace.this.id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = data.azurerm_client_config.current.object_id
}
