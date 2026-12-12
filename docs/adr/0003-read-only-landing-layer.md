# ADR 0003: Read-only landing layer, transformations as native Snowflake tables

Status: Accepted

## Context

Snowflake can read externally managed Iceberg tables and, in some configurations, write to them. dbt's support for writing Iceberg tables through an external catalog is still limited (basic table materialisation only, no incremental models through a Glue catalog-linked database at the time of writing).

## Decision

- The `LANDING` schema holds the Tableflow Iceberg tables. Snowflake only reads them, through a read-only external volume (`ALLOW_WRITES = FALSE`).
- dbt builds `STAGING` and `MARTS` as native Snowflake tables, using incremental models.

## Reasons

- Tableflow is the single writer of the landing tables, so there is no risk of two engines committing to the same Iceberg table.
- Incremental dbt models keep compute cost low as event volumes grow.
- Clear medallion layers: landing (as received), staging (typed, flattened, de-duplicated), marts (business-ready, dimensional).

## Consequences

- Staging and marts are not Iceberg, so engines other than Snowflake read only the landing layer. If cross-engine access to curated data becomes a requirement, revisit with Snowflake-managed Iceberg tables for the marts.
- Landing tables refresh automatically (`AUTO_REFRESH = TRUE`); dbt source freshness checks alert if data stops arriving.
