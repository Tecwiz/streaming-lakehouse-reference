# Azure variant

The streaming lakehouse pattern on Azure: Event Hubs (Kafka endpoint), Fabric Eventstream, a Fabric Lakehouse as the read-only landing layer, and dbt models in a Fabric Warehouse.

| Folder | What it holds |
|---|---|
| `terraform/` | Resource group, Event Hubs namespace and event hub, the Eventstream consumer group and listen-only policy, and the Data Sender role for the person running Terraform |
| `dbt/` | Staging and marts for Fabric Warehouse (T-SQL), reading the landing lakehouse by three-part name |
| `scripts/produce_to_event_hubs.py` | Sends the same sample events as the AWS path, with an Entra ID token and a schema check before sending |
| `scripts/verify_fabric.py` | Checks counts, duplicates, the email mask and that landing cannot be written from SQL |

The Fabric items are created in the Fabric portal, following [the runbook](../docs/runbook-real-account-azure.md). Why, and what was traded off: [ADR 0011](../docs/adr/0011-azure-variant-event-hubs-and-fabric.md), [ADR 0012](../docs/adr/0012-entra-sign-in-and-one-listen-key.md), [ADR 0013](../docs/adr/0013-schema-contract-without-a-full-registry.md).

Status: tested offline only. The end-to-end run is untested until the runbook has passed.
