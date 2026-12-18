# ADR 0011: Azure variant with Event Hubs, Fabric Eventstream, Lakehouse and Warehouse

Status: Proposed (untested against live accounts)

## Context

The reference pattern runs on AWS: Kafka in Confluent Cloud, Tableflow writing Iceberg tables to S3, Glue as the catalog and Snowflake reading the tables in place (ADR 0001 to 0003). The same need comes up on Azure: Kafka clients already exist, analysts want typed tables, and the platform team wants one copy of the data with a read-only landing layer.

The variant has to keep the pattern's rules:

1. Producers keep their Kafka client.
2. A managed service, not custom code, turns the stream into tables.
3. One copy of the data, in an open table format.
4. The landing layer is written by that service only. Transformations happen downstream in dbt.
5. It can be proven in free trials and torn down the same day.

Options considered:

| Option | Kafka | Stream to table | Query and dbt | Notes |
|---|---|---|---|---|
| A. Event Hubs, Fabric Eventstream, Lakehouse, Warehouse | Event Hubs Kafka endpoint | Eventstream, no code | Fabric Warehouse with dbt-fabric | All Azure-native; Fabric has a 60-day trial |
| B. Event Hubs, Capture to ADLS Gen2, Snowflake on Azure | Event Hubs Kafka endpoint | Capture writes Avro files, not tables | Snowflake | Needs a loader per topic: breaks rule 2 |
| C. Confluent Cloud on Azure, Tableflow, Snowflake | Confluent | Tableflow | Snowflake | Closest to the AWS path, but a second Confluent and Snowflake trial, and less to learn about Azure |

## Decision

Use option A.

- **Event Hubs Standard** namespace with one throughput unit and auto-inflate off. Standard is the lowest tier with the Kafka endpoint. The event hub is named `orders.events.v1`, so Kafka clients use the same topic name as on AWS.
- **Fabric Eventstream** reads the event hub with its own consumer group and writes a **Delta** table, `orders_events`, in the lakehouse `lakehouse_landing`. Delta in OneLake is the open table format on this side.
- **Read-only landing.** The lakehouse SQL analytics endpoint is read-only by design, so SQL users and dbt cannot change the landing table. Eventstream is its only writer.
- **dbt-fabric** builds `staging` and `marts` in the Warehouse `lakehouse_wh`, reading landing with a three-part name. The models are the same as on AWS, written in T-SQL.
- **Masking** uses Fabric dynamic data masking (`email()`) on `marts.dim_customer.customer_email`, set by a dbt post-hook so it survives every rebuild.
- **Terraform for Azure, the portal for Fabric.** Terraform creates the Event Hubs side. The Fabric items (workspace, lakehouse, warehouse, eventstream) are created in the Fabric portal by following the runbook, because the Fabric Terraform provider does not support trial capacities and the Eventstream connection needs a key that the person enters themselves (ADR 0012).
- **Same events, same expected counts.** The Azure producer reuses the AWS generator, so `verify_fabric.py` checks the same numbers as `verify_snowflake.py`.

## Consequences

- Staging is rebuilt in full on each run. The AWS path merges incrementally. An incremental Fabric model is a follow-up once the full build is proven.
- Event Hubs offsets are not written to the lakehouse. Staging keeps the first copy of each `event_id` by the enqueued time Eventstream records. If Eventstream does not add that column, the runbook sets two dbt vars and one copy is still kept per event.
- Fabric workspace Admins, Members and Contributors see real email addresses. Proving that a read-only user sees masked values needs a second Entra user and is not part of the first run.
- The Fabric items are not in code, so a second environment would mean repeating the portal steps. With a paid Fabric capacity, the Fabric Terraform provider could create them.
- Delta, not Iceberg, is the table format on this side. Fabric can expose Delta tables to Iceberg readers, which would let Snowflake read the same table; that is not tried here.
- Zone redundancy is off (Checkov CKV_AZURE_228 is skipped with a reason) because the namespace lives for one afternoon.

## Pages checked (December 2026)

- Microsoft, [Event Hubs pricing](https://azure.microsoft.com/en-gb/pricing/details/event-hubs/): Apache Kafka is not available on Basic, available on Standard and above; throughput units are billed hourly; Standard keeps events up to 7 days.
- Microsoft Learn, [Compare Event Hubs tiers](https://learn.microsoft.com/en-us/azure/event-hubs/compare-tiers): 20 consumer groups per event hub on Standard.
- Microsoft Learn, [Add a lakehouse destination to an eventstream](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/event-streams/add-destination-lakehouse): columns missing from incoming data are written as null; a change in record shape can drop columns or records.
- Microsoft Learn, [Lakehouse SQL analytics endpoint](https://learn.microsoft.com/fabric/data-engineering/lakehouse-sql-analytics-endpoint): read-only over Delta tables, no insert, update or delete.
- Microsoft Learn, [Query the SQL analytics endpoint or Warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/query-warehouse): cross-database queries within one workspace.
- Microsoft Learn, [Dynamic data masking in Fabric data warehousing](https://learn.microsoft.com/fabric/data-warehouse/dynamic-data-masking): `email()` mask; Admin, Member and Contributor roles see unmasked data.
- Microsoft Learn, [Set up dbt for Fabric Data Warehouse](https://learn.microsoft.com/en-us/fabric/data-warehouse/tutorial-setup-dbt): `authentication: CLI`, ODBC Driver 18.
- Microsoft Fabric Terraform provider, `docs/index.md` in [microsoft/terraform-provider-fabric](https://github.com/microsoft/terraform-provider-fabric) (December 2026): trial capacity is not supported.
- HashiCorp azurerm provider 5.16, `website/docs/r/eventhub*.html.markdown` and `role_assignment.html.markdown` in [hashicorp/terraform-provider-azurerm](https://github.com/hashicorp/terraform-provider-azurerm): arguments used in `azure/terraform` match. `subscription_id` can come from the Azure CLI.
