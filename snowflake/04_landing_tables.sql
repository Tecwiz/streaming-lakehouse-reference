-- 04: landing tables. One Iceberg table per Tableflow topic, read in place.
-- Run after the second terraform apply and once Tableflow shows the table as running.
-- CATALOG_TABLE_NAME is the topic name as it appears in Glue.

USE ROLE LAKEHOUSE_ADMIN;
USE SCHEMA LAKEHOUSE.LANDING;

CREATE ICEBERG TABLE IF NOT EXISTS ORDERS_EVENTS_V1
  EXTERNAL_VOLUME = 'LAKEHOUSE_ICEBERG_VOL'
  CATALOG = 'LAKEHOUSE_GLUE_CATALOG'
  CATALOG_TABLE_NAME = 'orders.events.v1'
  AUTO_REFRESH = TRUE
  COMMENT = 'Tableflow: orders.events.v1 (append-only, one row per event)';

-- Checks
SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION('LAKEHOUSE.LANDING.ORDERS_EVENTS_V1');
SELECT COUNT(*) AS row_count FROM ORDERS_EVENTS_V1;

-- Tableflow adds Kafka metadata columns (key, partition, offset, timestamp, headers) next to the
-- payload fields. Their exact names depend on the table's metadata column naming scheme, so check
-- them here and set the matching dbt vars in dbt/dbt_project.yml.
DESC ICEBERG TABLE ORDERS_EVENTS_V1;
