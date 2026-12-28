# ADR 0010: Prove the Snowflake half with a stand-in loader when Confluent is not available

Status: Accepted. Live run passed on 28 December 2026: dbt 19 of 19 on a full and an incremental build, verify 11 of 11, including masked email for the reader and refused writes to landing by the transformer and the landing schema's owner.

## Context

ADR 0009 moved the streaming proof to Confluent-managed storage because the AWS account could not be used. The Confluent Cloud sign-up then failed for several days ("Sign up is temporarily unavailable"), by email and by GitHub. With no Confluent account there is no Tableflow and no Kafka topic, so neither the original design nor ADR 0009 can run yet.

A Snowflake trial account is available, and the companion agent gateway has already passed its live tests on it. Everything in this pattern after landing runs in Snowflake: the three roles, read-only landing, dbt staging and marts, masking, and the verify script.

## Decision

Run the Snowflake half now, with a loader role standing in for Tableflow.

- `snowflake/04s_landing_table_standin.sql` creates `LAKEHOUSE.LANDING.ORDERS_EVENTS_V1` as a native table with the same payload columns and the same Kafka metadata columns (`$$partition`, `$$offset`, `$$timestamp`) as a Tableflow table. A new role, `LAKEHOUSE_LOADER`, owns it and is the only role that can write to it, as Tableflow is the only writer to the Iceberg table (ADR 0003).
- `scripts/load_landing_standin.py` signs in as that role with key-pair authentication and appends the same events the producer sends, with consecutive offsets. Running it again appends another whole copy, as re-running the producer would.
- `snowflake/01`, `05`, the dbt project and `scripts/verify_snowflake.py` run unchanged. The verify script's 11 checks cover counts, de-duplication, masking for the reader, real values for the transformer, the reader's lack of access to landing, and refused writes to landing by the transformer and by the landing schema's owner.
- dbt runs twice, so the incremental merge path runs as well as the first full build.

## Consequences

- The run proves the Snowflake side of the design live. It does not prove Kafka, Schema Registry, Tableflow, Iceberg, the catalog, our own bucket or Glue. The README says exactly which parts passed.
- The landing table is a native table, not an Iceberg table, so Iceberg-specific behaviour in Snowflake (auto-refresh, metadata column types from Tableflow) is still untested.
- When a Confluent account is available, the ADR 0009 runbook proves the streaming half; when an AWS account that allows outside roles is available, the original runbook proves the whole design.

## Pages checked (December 2026)

- Confluent Cloud sign-up page, tried on 27 and 28 December 2026 by email and with GitHub: "Sign up is temporarily unavailable. Please try again later."
- Snowflake, [Overview of access control](https://docs.snowflake.com/en/user-guide/security-access-control-overview), [Access control privileges](https://docs.snowflake.com/en/user-guide/security-access-control-privileges) and [GRANT OWNERSHIP](https://docs.snowflake.com/en/sql-reference/sql/grant-ownership).
