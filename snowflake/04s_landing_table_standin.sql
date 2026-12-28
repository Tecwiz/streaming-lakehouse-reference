-- 04s: landing table for a run without Tableflow (no Confluent account): a native table that a
-- loader role fills, standing in for the Iceberg table Tableflow would publish (ADR 0010).
-- Same name, same payload columns and the same Kafka metadata columns as a Tableflow table, so
-- 05, dbt and the verify script run unchanged. Safe to run again.
-- snow sql -f 04s_landing_table_standin.sql -D "admin_user=..."

USE ROLE SECURITYADMIN;
CREATE ROLE IF NOT EXISTS LAKEHOUSE_LOADER COMMENT = 'Stand-in for Tableflow: the only role that writes to landing';
GRANT ROLE LAKEHOUSE_LOADER TO ROLE SYSADMIN;
GRANT ROLE LAKEHOUSE_LOADER TO USER <% admin_user %>;

USE ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE LAKEHOUSE_WH TO ROLE LAKEHOUSE_LOADER;

-- ACCOUNTADMIN creates the table and hands it to the loader, so the landing schema's owner
-- (LAKEHOUSE_ADMIN) cannot write to it, just as nobody but Tableflow can write to an Iceberg table.
USE ROLE ACCOUNTADMIN;
GRANT USAGE ON DATABASE LAKEHOUSE TO ROLE LAKEHOUSE_LOADER;
GRANT USAGE ON SCHEMA LAKEHOUSE.LANDING TO ROLE LAKEHOUSE_LOADER;
CREATE TABLE IF NOT EXISTS LAKEHOUSE.LANDING.ORDERS_EVENTS_V1 (
  EVENT_ID        VARCHAR,
  EVENT_TYPE      VARCHAR,
  EVENT_TIME      VARCHAR,
  ORDER_ID        VARCHAR,
  CUSTOMER_ID     VARCHAR,
  CUSTOMER_EMAIL  VARCHAR,
  CURRENCY        VARCHAR,
  TOTAL_AMOUNT    FLOAT,
  ITEM_COUNT      NUMBER,
  CHANNEL         VARCHAR,
  "$$partition"   NUMBER,
  "$$offset"      NUMBER,
  "$$timestamp"   TIMESTAMP_LTZ
) COMMENT = 'Stand-in for the Tableflow table orders.events.v1 (append-only, one row per event)';
GRANT OWNERSHIP ON TABLE LAKEHOUSE.LANDING.ORDERS_EVENTS_V1 TO ROLE LAKEHOUSE_LOADER COPY CURRENT GRANTS;
GRANT SELECT ON TABLE LAKEHOUSE.LANDING.ORDERS_EVENTS_V1 TO ROLE LAKEHOUSE_TRANSFORMER;
