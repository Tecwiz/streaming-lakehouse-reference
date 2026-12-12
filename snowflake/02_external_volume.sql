-- 02: read-only external volume over the Tableflow bucket.
-- Replace the placeholders with the Terraform outputs bucket_name and snowflake_read_role_arn
-- (the planned ARN is fine on the first pass; the role itself is created on the second apply).

USE ROLE LAKEHOUSE_ADMIN;

CREATE EXTERNAL VOLUME IF NOT EXISTS LAKEHOUSE_ICEBERG_VOL
  STORAGE_LOCATIONS = (
    (
      NAME = 'tableflow-s3'
      STORAGE_PROVIDER = 'S3'
      STORAGE_BASE_URL = 's3://<bucket_name>/'
      STORAGE_AWS_ROLE_ARN = '<snowflake_read_role_arn>'
      ENCRYPTION = (TYPE = 'AWS_SSE_KMS' KMS_KEY_ID = '<kms_key_arn>')
    )
  )
  ALLOW_WRITES = FALSE
  COMMENT = 'Tableflow writes; Snowflake only reads';

-- Copy STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID from the output into
-- terraform.tfvars (snowflake_iam_user_arn and snowflake_external_ids).
DESC EXTERNAL VOLUME LAKEHOUSE_ICEBERG_VOL;
