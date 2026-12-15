# Set-up order

The AWS roles and the Confluent and Snowflake integrations each need identifiers the other side issues, so set-up runs in this order. Every Terraform step is plan, review, then apply.

| Step | Where | What | Output you carry forward |
|---|---|---|---|
| 1 | Confluent | Create topic `orders.events.v1`, register `schemas/order_event.schema.json`, set subject compatibility to `FULL` | Environment ID, cluster ID |
| 2 | Terraform (first apply) | `terraform/environments/dev`: bucket, KMS key, Glue database, Confluent provider integration, Confluent IAM role, catalog integration, Tableflow on `orders.events.v1` | `bucket_name`, `snowflake_read_role_arn` (planned) |
| 3 | Confluent | Check Tableflow shows the topic as running and the table appears in the Glue database | |
| 4 | Snowflake | Run `snowflake/01` then `02` | `STORAGE_AWS_IAM_USER_ARN`, `STORAGE_AWS_EXTERNAL_ID` |
| 5 | Snowflake | Run `snowflake/03` | `GLUE_AWS_IAM_USER_ARN`, `GLUE_AWS_EXTERNAL_ID` |
| 6 | Terraform (second apply) | `scripts/snowflake_trust_tfvars.py` writes `snowflake_iam_user_arn` and both external IDs from the `DESC` output; plan and apply. This creates the read-only role Snowflake assumes | |
| 7 | Snowflake | Run `snowflake/04` and `05` | Row count, metadata column names |
| 8 | dbt | Set the metadata column vars in `dbt_project.yml` if they differ, then `dbt build` (applies the masking policy) and `dbt source freshness` | |
| 9 | Check | `scripts/verify_snowflake.py --expected <counts from produce_sample_events.py --summary>` | PASS or FAIL per check |

## Things to check on first deployment

These depend on product versions and account settings, so confirm them in your sandbox rather than assuming:

1. **Glue table name.** The docs do not say how Tableflow names a table for a topic with dots in it. Read it with `aws glue get-tables` and pass it to `snowflake/04` as `catalog_table_name`.
2. **Metadata column names.** `DESC ICEBERG TABLE` shows the Kafka metadata columns Tableflow added. Set the three `kafka_*_column` vars to match.
3. **Column name case.** If Snowflake shows the payload columns in lower case and requires quotes, quote them in `stg_orders__events.sql`.
4. **Event time type.** Tableflow maps a JSON Schema `date-time` string to a timestamp or a string depending on the schema; `to_timestamp_tz` accepts either.
5. **IAM trust.** If Tableflow reports it cannot assume the role, compare the role's trust policy with the provider integration's IAM role ARN and external ID in the Confluent console.
6. **Glue and Snowflake identities.** If `DESC` shows the same IAM user for the external volume and the catalog integration, one ARN with two external IDs is enough, which is what the module expects. If they differ, `snowflake_trust_tfvars.py` stops and the trust policy needs extending.
7. **Secondary roles.** Newer Snowflake users default to all secondary roles, so a session started as `LAKEHOUSE_READER` can also use the transformer's grants. The verify script runs `USE SECONDARY ROLES NONE`; do the same when testing roles by hand.

## Teardown

1. `DROP DATABASE LAKEHOUSE;` then drop the catalog integration and external volume in Snowflake.
2. Remove the products from `products.yaml` and apply, so Tableflow stops.
3. Set `force_destroy_bucket = true` (sandbox only) and run `terraform destroy`.
