/* ============================================================================
   FILE  : 10_monitoring.sql
   USAGE : Read-only health, row count and cost checks. Changes nothing.
   RUN AS: ACCOUNTADMIN (needed for credit views)
   NOTE  : Run one section at a time. PROD queries work only after 08.
           Running SELECTs wakes the analytics warehouse for about a minute.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE flowbridge_analytics_wh;


--------------------------- Row Count Of Every Table --------------------------
-- Usage : all DEV and PROD tables in one result

SELECT
    table_catalog AS database_name,
    table_schema  AS schema_name,
    table_name,
    CASE
        WHEN is_dynamic = 'YES'   THEN 'DYNAMIC'
        WHEN is_transient = 'YES' THEN 'TRANSIENT'
        ELSE 'PERMANENT'
    END AS table_kind,
    row_count,
    ROUND(bytes / 1024 / 1024, 3) AS size_mb,
    last_altered
FROM flowbridge_dev_db.information_schema.tables
WHERE table_type = 'BASE TABLE'
UNION ALL
SELECT
    table_catalog AS database_name,
    table_schema  AS schema_name,
    table_name,
    CASE
        WHEN is_dynamic = 'YES'   THEN 'DYNAMIC'
        WHEN is_transient = 'YES' THEN 'TRANSIENT'
        ELSE 'PERMANENT'
    END AS table_kind,
    row_count,
    ROUND(bytes / 1024 / 1024, 3) AS size_mb,
    last_altered
FROM flowbridge_prod_db.information_schema.tables
WHERE table_type = 'BASE TABLE'
ORDER BY database_name, schema_name, table_name;

--------------------------- Pipeline Reconciliation ---------------------------
-- Usage : compare layers. PROD order ids start with ORD-3 or ORD-4

SELECT
    'DEV' AS env,
    (SELECT COUNT(*) FROM flowbridge_dev_db.bronze_sch.raw_orders)  AS raw_rows,
    (SELECT COUNT(*) FROM flowbridge_dev_db.silver_sch.stg_orders)  AS stg_rows,
    (SELECT COUNT(*) FROM flowbridge_dev_db.silver_sch.dead_letter) AS rejected_rows,
    (SELECT COUNT(*) FROM flowbridge_dev_db.silver_sch.fact_orders) AS fact_rows,
    (SELECT COUNT(*) FROM flowbridge_dev_db.gold_sch.agg_base)      AS agg_base_rows,
    (SELECT MIN(order_id) FROM flowbridge_dev_db.gold_sch.agg_base) AS first_order,
    (SELECT MAX(order_id) FROM flowbridge_dev_db.gold_sch.agg_base) AS last_order;

SELECT
    'PROD' AS env,
    (SELECT COUNT(*) FROM flowbridge_prod_db.bronze_sch.raw_orders)  AS raw_rows,
    (SELECT COUNT(*) FROM flowbridge_prod_db.silver_sch.stg_orders)  AS stg_rows,
    (SELECT COUNT(*) FROM flowbridge_prod_db.silver_sch.dead_letter) AS rejected_rows,
    (SELECT COUNT(*) FROM flowbridge_prod_db.silver_sch.fact_orders) AS fact_rows,
    (SELECT COUNT(*) FROM flowbridge_prod_db.gold_sch.agg_base)      AS agg_base_rows,
    (SELECT MIN(order_id) FROM flowbridge_prod_db.gold_sch.agg_base) AS first_order,
    (SELECT MAX(order_id) FROM flowbridge_prod_db.gold_sch.agg_base) AS last_order;

------------------------------- Rejected Records ------------------------------
-- Usage : why rows went to dead_letter

SELECT 'DEV' AS env, SPLIT_PART(error_reason, ':', 1) AS reason, COUNT(*) AS rejected_rows
FROM flowbridge_dev_db.silver_sch.dead_letter
GROUP BY 1, 2
UNION ALL
SELECT 'PROD' AS env, SPLIT_PART(error_reason, ':', 1) AS reason, COUNT(*) AS rejected_rows
FROM flowbridge_prod_db.silver_sch.dead_letter
GROUP BY 1, 2
ORDER BY env, rejected_rows DESC;

-------------------------------- Object Status --------------------------------
-- Usage : pipes, streams, tasks, dynamic tables, alerts

SELECT SYSTEM$PIPE_STATUS('flowbridge_dev_db.bronze_sch.supply_chain_pipe');
SELECT SYSTEM$PIPE_STATUS('flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod');

SHOW STREAMS IN DATABASE flowbridge_dev_db;
SHOW STREAMS IN DATABASE flowbridge_prod_db;
SHOW TASKS IN DATABASE flowbridge_dev_db;
SHOW TASKS IN DATABASE flowbridge_prod_db;
SHOW DYNAMIC TABLES IN DATABASE flowbridge_dev_db;
SHOW DYNAMIC TABLES IN DATABASE flowbridge_prod_db;
SHOW ALERTS IN DATABASE flowbridge_dev_db;
SHOW ALERTS IN DATABASE flowbridge_prod_db;

------------------------------- File Loads (24h) ------------------------------
-- Usage : what Snowpipe loaded and any errors

SELECT 'DEV' AS env, file_name, status, row_count, error_count, first_error_message, last_load_time
FROM TABLE(flowbridge_dev_db.information_schema.copy_history(
    TABLE_NAME => 'flowbridge_dev_db.bronze_sch.raw_orders',
    START_TIME => DATEADD(HOUR, -24, CURRENT_TIMESTAMP())
))
UNION ALL
SELECT 'PROD' AS env, file_name, status, row_count, error_count, first_error_message, last_load_time
FROM TABLE(flowbridge_prod_db.information_schema.copy_history(
    TABLE_NAME => 'flowbridge_prod_db.bronze_sch.raw_orders',
    START_TIME => DATEADD(HOUR, -24, CURRENT_TIMESTAMP())
))
ORDER BY last_load_time DESC;

------------------------------- Task Runs (24h) -------------------------------
-- Usage : latest runs and failures

SELECT database_name, name, state, error_message, scheduled_time, completed_time
FROM TABLE(flowbridge_dev_db.information_schema.task_history(
    SCHEDULED_TIME_RANGE_START => DATEADD(HOUR, -24, CURRENT_TIMESTAMP()),
    RESULT_LIMIT               => 1000
))
WHERE database_name LIKE 'FLOWBRIDGE%'
  AND state <> 'SKIPPED'
ORDER BY scheduled_time DESC
LIMIT 50;

--------------------------- Dynamic Table Refreshes ---------------------------
-- Usage : latest gold refreshes

SELECT database_name, name, state, state_message, refresh_start_time, refresh_end_time
FROM TABLE(flowbridge_dev_db.information_schema.dynamic_table_refresh_history())
WHERE database_name LIKE 'FLOWBRIDGE%'
ORDER BY refresh_start_time DESC
LIMIT 50;

------------------------ Credits - Warehouses (7 days) ------------------------
-- Usage : can lag by a few hours

SELECT warehouse_name, DATE(start_time) AS usage_date, ROUND(SUM(credits_used), 4) AS credits
FROM snowflake.account_usage.warehouse_metering_history
WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
  AND warehouse_name LIKE 'FLOWBRIDGE%'
GROUP BY 1, 2
ORDER BY usage_date DESC, warehouse_name;

----------------------- Credits - All Services (7 days) -----------------------
-- Usage : includes Snowpipe and other serverless costs

SELECT usage_date, service_type, ROUND(SUM(credits_used), 4) AS credits
FROM snowflake.account_usage.metering_daily_history
WHERE usage_date >= DATEADD(DAY, -7, CURRENT_DATE())
GROUP BY 1, 2
ORDER BY usage_date DESC, credits DESC;

---------------------- Credits - Reader Account (7 days) ----------------------
-- Usage : you pay for the partner warehouse

SELECT reader_account_name, warehouse_name, ROUND(SUM(credits_used), 4) AS credits
FROM snowflake.reader_account_usage.warehouse_metering_history
WHERE start_time >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
GROUP BY 1, 2;

------------------------------------ Limits -----------------------------------
-- Usage : monthly quota used per resource monitor

SHOW RESOURCE MONITORS LIKE 'FLOWBRIDGE%';
SHOW WAREHOUSES LIKE 'FLOWBRIDGE%';
