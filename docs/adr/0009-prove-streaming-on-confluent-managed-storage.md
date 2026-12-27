# ADR 0009: Prove the streaming half on Confluent-managed storage, read with DuckDB

Status: Accepted (offline tests pass; live run pending)

## Context

ADR 0008 planned one real-account run: Tableflow writing Iceberg tables to our own S3 bucket, AWS Glue as the catalog, and Snowflake reading the tables. Snowflake and the agent gateway passed their live tests on a trial account. The AWS part could not go ahead.

AWS now has two sign-up routes. An account opened through the new route ("Sign up for AWS (new)", with projects and no root user) carries a resource control policy that AWS manages and the owner cannot change. Its statement `DenyAnyoneOutsideMyOrgAndAWS` denies `sts:*`, `s3:*` and `kms:*` to any principal outside the account's own organisation. Both Tableflow (bring-your-own-storage) and Snowflake (external volume and Glue catalog integration) reach the bucket by assuming a role in our account from their own AWS accounts, so both are refused. Lifting the policy means activating advanced features, which needs the paid plan and cannot be undone. The Free plan is one per person, so a second, classic account is not an option either.

Options considered:

1. **Activate advanced features** and run the original design. Proves everything, but moves the account to a paid plan for good.
2. **Tableflow on Confluent-managed storage, read by Snowflake.** Not possible: managed storage can only be read with credentials vended by Tableflow's Iceberg REST catalog, and Confluent documents that the catalog does not vend storage credentials to Snowflake.
3. **Tableflow on Confluent-managed storage, read by DuckDB** through the same catalog, with the existing dbt models built on DuckDB. No AWS account, no cost beyond the Confluent trial.

## Decision

Use option 3 for the trial run, and keep the AWS design as the reference.

- `terraform/environments/trial-managed` switches Tableflow on with `managed_storage {}`. It reads the same `products.yaml` as `dev`, so onboarding is still one entry.
- `scripts/verify_duckdb.py` attaches the Tableflow catalog in DuckDB as Confluent's guide describes, waits until every produced event has landed, copies the table into a local DuckDB file, and checks staging and marts against the counts the sample generator predicts (ADR 0008).
- The dbt models stay one set. Five small macros (`dbt/macros/cross_engine.sql`) cover the expressions that differ between Snowflake and DuckDB; the masking post-hook and clustering only apply on Snowflake.
- CI builds the dbt project on DuckDB against a fake table shaped like a Tableflow table, so the DuckDB path is tested on every push.

## Consequences

- The run proves Kafka, Schema Registry `FULL`, Tableflow, Iceberg, the catalog and the dbt models end to end. It does not prove our own bucket, KMS, Glue, the IAM trust hand-offs or Snowflake reading the streaming table. The README keeps those marked untested.
- dbt reads a snapshot of the Iceberg table rather than the table itself, so freshness in this run is the snapshot's freshness.
- The read-only landing rule (ADR 0003) is not tested here: DuckDB can write to some Iceberg REST catalogs, and a write test against the live table is not worth the risk. Masking is not tested here either; the Snowflake gateway run covers masking in Snowflake.
- Anyone using an AWS account opened through the new sign-up route needs advanced features (paid plan) for the reference design. The runbook says so.

## Pages checked (December 2026)

- AWS, [Managed policies for your organization](https://docs.aws.amazon.com/accounts/latest/reference/scps-and-rcps-for-projects.html): `DenyAnyoneOutsideMyOrgAndAWS` on `sts:*`, `s3:*`, `kms:*` with `aws:PrincipalOrgID` not equal to `aws:ResourceOrgID`; the policy cannot be modified.
- AWS, [Activate advanced AWS features](https://docs.aws.amazon.com/accounts/latest/reference/activate-advanced-features.html) and [Compare sign-up options](https://docs.aws.amazon.com/accounts/latest/reference/sign-up-for-aws.html): activation cannot be reversed; projects have no root user.
- Confluent, [Tableflow overview](https://docs.confluent.io/cloud/current/topics/tableflow/overview.html): managed storage is readable only with credentials vended by the Tableflow Iceberg REST catalog.
- Confluent, [Integrate Tableflow with Snowflake Horizon Catalog](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/catalog-integration/integrate-with-snowflake-horizon-catalog.html): no credential vending to Snowflake; managed-storage topics cannot be federated.
- Confluent, [Query Tableflow tables with DuckDB](https://docs.confluent.io/cloud/current/topics/tableflow/how-to-guides/query-engines/query-with-duckdb.html).
- Confluent Terraform provider 2.97.0, `confluent_tableflow_topic` (`managed_storage {}`).
