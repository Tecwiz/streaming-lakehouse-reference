-- 02: read-only external volume over the Tableflow bucket.
-- Placeholders come from the Terraform outputs bucket_name, snowflake_read_role_arn and kms_key_arn
-- (the planned role ARN is fine on the first pass; the role itself is created on the second apply).
-- With Snowflake CLI: snow sql -f 02_external_volume.sql -D "bucket_name=..." -D "snowflake_read_role_arn=..." -D "kms_key_arn=..."
-- In Snowsight, replace each template placeholder by hand.

USE ROLE LAKEHOUSE_ADMIN;

CREATE EXTERNAL VOLUME IF NOT EXISTS LAKEHOUSE_ICEBERG_VOL
  STORAGE_LOCATIONS = (
    (
      NAME = 'tableflow-s3'
      STORAGE_PROVIDER = 'S3'
      STORAGE_BASE_URL = 's3://<% bucket_name %>/'
      STORAGE_AWS_ROLE_ARN = '<% snowflake_read_role_arn %>'
      ENCRYPTION = (TYPE = 'AWS_SSE_KMS' KMS_KEY_ID = '<% kms_key_arn %>')
    )
  )
  ALLOW_WRITES = FALSE
  COMMENT = 'Tableflow writes; Snowflake only reads';

-- STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID from this output go into Terraform
-- (snowflake_iam_user_arn and snowflake_external_ids). scripts/snowflake_trust_tfvars.py does this.
DESC EXTERNAL VOLUME LAKEHOUSE_ICEBERG_VOL;
