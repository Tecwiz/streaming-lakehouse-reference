-- 03: catalog integration with AWS Glue.
-- This uses the Glue Data Catalog API. Snowflake also supports the Glue Iceberg REST endpoint
-- (CATALOG_SOURCE = ICEBERG_REST), which adds catalog-vended credentials; see ADR 0002.

-- With Snowflake CLI, pass each template placeholder with -D "name=value". In Snowsight, replace them by hand.

USE ROLE LAKEHOUSE_ADMIN;

CREATE CATALOG INTEGRATION IF NOT EXISTS LAKEHOUSE_GLUE_CATALOG
  CATALOG_SOURCE = GLUE
  CATALOG_NAMESPACE = '<% glue_database_name %>'
  TABLE_FORMAT = ICEBERG
  GLUE_AWS_ROLE_ARN = '<% snowflake_read_role_arn %>'
  GLUE_CATALOG_ID = '<% aws_account_id %>'
  GLUE_REGION = '<% aws_region %>'
  ENABLED = TRUE
  COMMENT = 'Reads Tableflow table metadata from Glue';

-- GLUE_AWS_IAM_USER_ARN and GLUE_AWS_EXTERNAL_ID go into Terraform too (scripts/snowflake_trust_tfvars.py),
-- then terraform apply runs again so the read-only role trusts both Snowflake identities.
DESC CATALOG INTEGRATION LAKEHOUSE_GLUE_CATALOG;
