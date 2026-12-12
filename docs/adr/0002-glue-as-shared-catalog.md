# ADR 0002: Use AWS Glue as the shared Iceberg catalog

Status: Accepted

## Context

Iceberg tables need a catalog that tells engines where the current metadata file is. Tableflow can serve tables from its own Iceberg REST catalog, or publish them to an external catalog such as AWS Glue. Snowflake can read from either: through a Glue catalog integration, or by federating to a REST catalog with a catalog-linked database.

## Decision

Publish Tableflow tables to the AWS Glue Data Catalog and connect Snowflake to Glue through a catalog integration.

## Reasons

- Glue is already the catalog for other AWS-based data in most estates, so the tables are discoverable alongside everything else and usable from Athena and Spark without extra set-up.
- Access is controlled with IAM (and Lake Formation where used), which security teams already govern.
- The consuming platform does not need credentials for Confluent.

## Consequences

- Tableflow names the Glue database after the Kafka cluster ID unless a custom database name is set. This repo sets one, so names are readable.
- Glue tables published by Tableflow must be treated as read-only by every consumer. Tableflow keeps their metadata in sync.
- Do not switch on Glue or Lake Formation compaction for these tables. Tableflow manages compaction itself.
- Revisit if the consuming platform standardises on catalog-linked databases against Tableflow's REST catalog.
