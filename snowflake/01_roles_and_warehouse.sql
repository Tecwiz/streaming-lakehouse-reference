-- 01: roles, warehouse and databases.
-- Placeholders use Snowflake CLI template syntax: snow sql -f 01_roles_and_warehouse.sql -D "admin_user=..."
-- In Snowsight, replace each template placeholder by hand.
-- Run as a role that can create roles, warehouses and databases (for example SYSADMIN plus SECURITYADMIN).
-- Three roles keep loading, transformation and reading apart.

USE ROLE SECURITYADMIN;

CREATE ROLE IF NOT EXISTS LAKEHOUSE_ADMIN       COMMENT = 'Owns integrations and the landing layer';
CREATE ROLE IF NOT EXISTS LAKEHOUSE_TRANSFORMER COMMENT = 'Runs dbt: reads landing, writes staging and marts';
CREATE ROLE IF NOT EXISTS LAKEHOUSE_READER      COMMENT = 'Consumers: reads marts only';

GRANT ROLE LAKEHOUSE_READER      TO ROLE LAKEHOUSE_TRANSFORMER;
GRANT ROLE LAKEHOUSE_TRANSFORMER TO ROLE LAKEHOUSE_ADMIN;
GRANT ROLE LAKEHOUSE_ADMIN       TO ROLE SYSADMIN;

-- The person running set-up, dbt and the verify script uses all three roles directly.
-- In a shared account, grant these to the right people or service users instead.
GRANT ROLE LAKEHOUSE_ADMIN       TO USER <% admin_user %>;
GRANT ROLE LAKEHOUSE_TRANSFORMER TO USER <% admin_user %>;
GRANT ROLE LAKEHOUSE_READER      TO USER <% admin_user %>;

USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS LAKEHOUSE_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Queries and dbt runs for the streaming lakehouse';

CREATE DATABASE IF NOT EXISTS LAKEHOUSE COMMENT = 'Streaming lakehouse: LANDING (Iceberg), STAGING and MARTS (dbt)';
CREATE SCHEMA IF NOT EXISTS LAKEHOUSE.LANDING COMMENT = 'Read-only Iceberg tables written by Confluent Tableflow';
CREATE SCHEMA IF NOT EXISTS LAKEHOUSE.STAGING COMMENT = 'dbt: typed, flattened, de-duplicated';
CREATE SCHEMA IF NOT EXISTS LAKEHOUSE.MARTS   COMMENT = 'dbt: dimensional models for consumers';

GRANT USAGE ON WAREHOUSE LAKEHOUSE_WH TO ROLE LAKEHOUSE_READER;
GRANT OWNERSHIP ON DATABASE LAKEHOUSE TO ROLE LAKEHOUSE_ADMIN COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA LAKEHOUSE.LANDING TO ROLE LAKEHOUSE_ADMIN COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA LAKEHOUSE.STAGING TO ROLE LAKEHOUSE_TRANSFORMER COPY CURRENT GRANTS;
GRANT OWNERSHIP ON SCHEMA LAKEHOUSE.MARTS   TO ROLE LAKEHOUSE_TRANSFORMER COPY CURRENT GRANTS;

-- Integrations are account-level objects.
USE ROLE ACCOUNTADMIN;
GRANT CREATE EXTERNAL VOLUME ON ACCOUNT TO ROLE LAKEHOUSE_ADMIN;
GRANT CREATE INTEGRATION     ON ACCOUNT TO ROLE LAKEHOUSE_ADMIN;
