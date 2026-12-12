# ADR 0001: Use Confluent Tableflow instead of a sink connector

Status: Accepted

## Context

Analytics teams need streaming data in Snowflake. The options considered were:

1. **Snowflake sink connector** (managed Kafka Connect): writes rows into native Snowflake tables.
2. **Tableflow**: Confluent materialises the topic as an Apache Iceberg table in our own S3 bucket and publishes the table to a catalog.
3. **File drop**: producers or a batch job write files to S3 and a loader picks them up.

## Decision

Use Tableflow writing Iceberg tables to an S3 bucket we own ("bring your own storage"), with Snowflake reading the tables in place.

## Reasons

- One copy of the data in an open format that any Iceberg engine (Snowflake, Athena, Spark, DuckDB) can read.
- No connector to size, run or monitor per topic. Enabling a topic is one Terraform resource.
- Schema evolution is handled by Tableflow against Schema Registry, so consumers see a typed table, not raw JSON.
- The storage, encryption keys and access policies stay in our account.

## Consequences

- Tables are append-only by default: one row per event. Consumers needing current state per key either use upsert mode (needs a message key and full-state events, at extra cost) or build it in dbt. This design builds it in dbt.
- Tableflow suspends a table when a record breaks the schema rules. A recovery runbook is required ([suspended-table-recovery.md](../runbooks/suspended-table-recovery.md)).
- Data arrives in minutes, not seconds. Use cases needing sub-second latency should consume the topic directly.
