-- 04: landing tables. One Iceberg table per Tableflow topic, read in place.
-- Run after the second terraform apply and once Tableflow shows the table as running.
-- CATALOG_TABLE_NAME is the table name as it appears in Glue. Check it with
--   aws glue get-tables --database-name <glue_database_name> --query 'TableList[].Name'
-- because the docs do not say how Tableflow maps dots in topic names. Pass it with -D "catalog_table_name=...".

USE ROLE LAKEHOUSE_ADMIN;
USE WAREHOUSE LAKEHOUSE_WH;
USE SCHEMA LAKEHOUSE.LANDING;

CREATE ICEBERG TABLE IF NOT EXISTS ORDERS_EVENTS_V1
  EXTERNAL_VOLUME = 'LAKEHOUSE_ICEBERG_VOL'
  CATALOG = 'LAKEHOUSE_GLUE_CATALOG'
  CATALOG_TABLE_NAME = '<% catalog_table_name %>'
  AUTO_REFRESH = TRUE
  COMMENT = 'Tableflow: orders.events.v1 (append-only, one row per event)';

-- Checks
SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION('LAKEHOUSE.LANDING.ORDERS_EVENTS_V1');
SELECT COUNT(*) AS row_count FROM ORDERS_EVENTS_V1;

-- Tableflow adds Kafka metadata columns (key, partition, offset, timestamp, headers) next to the
-- payload fields. Their exact names depend on the table's metadata column naming scheme, so check
-- them here and set the matching dbt vars in dbt/dbt_project.yml.
DESC ICEBERG TABLE ORDERS_EVENTS_V1;
