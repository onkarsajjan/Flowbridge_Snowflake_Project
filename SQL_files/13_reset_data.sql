/* ============================================================================
   FILE  : 13_reset_data.sql
   USAGE : Empty all project data (DEV and PROD). Objects are kept.
   RUN AS: SYSADMIN
   FIRST : Stop generate_data.py (Ctrl+C).
   !!!  DELETES DATA. To reset only DEV, run only the DEV section.  !!!
   AFTER : Everything stays paused. Restart with 09_resume_and_verify.sql.
   ============================================================================ */

USE ROLE SYSADMIN;
USE WAREHOUSE flowbridge_pipeline_wh;


---------------------------------- DEV RESET ----------------------------------

-- 1. Pause loading and processing
ALTER PIPE flowbridge_dev_db.bronze_sch.supply_chain_pipe SET PIPE_EXECUTION_PAUSED = TRUE;
ALTER TASK flowbridge_dev_db.silver_sch.bronze_to_silver_task SUSPEND;
ALTER TASK flowbridge_dev_db.silver_sch.silver_to_star_task SUSPEND;

-- 2. Delete the data
TRUNCATE TABLE flowbridge_dev_db.bronze_sch.raw_orders;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.stg_orders;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.dead_letter;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.fact_orders;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.dim_customer;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.dim_product;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.dim_supplier;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.dim_warehouse;
TRUNCATE TABLE flowbridge_dev_db.silver_sch.dim_shipment;

-- 3. Recreate streams so no old rows are processed again
CREATE OR REPLACE STREAM flowbridge_dev_db.silver_sch.raw_orders_stream
    ON TABLE flowbridge_dev_db.bronze_sch.raw_orders
    APPEND_ONLY = TRUE;

CREATE OR REPLACE STREAM flowbridge_dev_db.silver_sch.stg_orders_stream
    ON TABLE flowbridge_dev_db.silver_sch.stg_orders;

-- 4. Empty the gold tables, then suspend them again
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_base RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_base REFRESH;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_order_fulfillment RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_order_fulfillment REFRESH;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_supplier_performance RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_supplier_performance REFRESH;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_inventory_turnover RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_inventory_turnover REFRESH;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_shipment_delays RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_shipment_delays REFRESH;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_base SUSPEND;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_order_fulfillment SUSPEND;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_supplier_performance SUSPEND;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_inventory_turnover SUSPEND;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_shipment_delays SUSPEND;

-- 5. Verify: every count should be 0
SELECT 'raw_orders' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.bronze_sch.raw_orders
UNION ALL SELECT 'stg_orders' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.stg_orders
UNION ALL SELECT 'dead_letter' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.dead_letter
UNION ALL SELECT 'fact_orders' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.fact_orders
UNION ALL SELECT 'dim_customer' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.dim_customer
UNION ALL SELECT 'dim_product' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.dim_product
UNION ALL SELECT 'dim_supplier' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.dim_supplier
UNION ALL SELECT 'dim_warehouse' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.dim_warehouse
UNION ALL SELECT 'dim_shipment' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.silver_sch.dim_shipment
UNION ALL SELECT 'agg_base' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.gold_sch.agg_base
UNION ALL SELECT 'agg_order_fulfillment' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.gold_sch.agg_order_fulfillment
UNION ALL SELECT 'agg_supplier_performance' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.gold_sch.agg_supplier_performance
UNION ALL SELECT 'agg_inventory_turnover' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.gold_sch.agg_inventory_turnover
UNION ALL SELECT 'agg_shipment_delays' AS table_name, COUNT(*) AS row_count FROM flowbridge_dev_db.gold_sch.agg_shipment_delays;


---------------------------------- PROD RESET ----------------------------------

-- 1. Pause loading and processing
ALTER PIPE flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod SET PIPE_EXECUTION_PAUSED = TRUE;
ALTER TASK flowbridge_prod_db.silver_sch.bronze_to_silver_task SUSPEND;
ALTER TASK flowbridge_prod_db.silver_sch.silver_to_star_task SUSPEND;

-- 2. Delete the data
TRUNCATE TABLE flowbridge_prod_db.bronze_sch.raw_orders;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.stg_orders;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.dead_letter;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.fact_orders;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.dim_customer;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.dim_product;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.dim_supplier;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.dim_warehouse;
TRUNCATE TABLE flowbridge_prod_db.silver_sch.dim_shipment;

-- 3. Recreate streams so no old rows are processed again
CREATE OR REPLACE STREAM flowbridge_prod_db.silver_sch.raw_orders_stream
    ON TABLE flowbridge_prod_db.bronze_sch.raw_orders
    APPEND_ONLY = TRUE;

CREATE OR REPLACE STREAM flowbridge_prod_db.silver_sch.stg_orders_stream
    ON TABLE flowbridge_prod_db.silver_sch.stg_orders;

-- 4. Empty the gold tables, then suspend them again
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_base RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_base REFRESH;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_order_fulfillment RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_order_fulfillment REFRESH;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_supplier_performance RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_supplier_performance REFRESH;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_inventory_turnover RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_inventory_turnover REFRESH;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_shipment_delays RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_shipment_delays REFRESH;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_base SUSPEND;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_order_fulfillment SUSPEND;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_supplier_performance SUSPEND;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_inventory_turnover SUSPEND;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_shipment_delays SUSPEND;

-- 5. Verify: every count should be 0
SELECT 'raw_orders' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.bronze_sch.raw_orders
UNION ALL SELECT 'stg_orders' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.stg_orders
UNION ALL SELECT 'dead_letter' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.dead_letter
UNION ALL SELECT 'fact_orders' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.fact_orders
UNION ALL SELECT 'dim_customer' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.dim_customer
UNION ALL SELECT 'dim_product' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.dim_product
UNION ALL SELECT 'dim_supplier' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.dim_supplier
UNION ALL SELECT 'dim_warehouse' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.dim_warehouse
UNION ALL SELECT 'dim_shipment' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.silver_sch.dim_shipment
UNION ALL SELECT 'agg_base' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.gold_sch.agg_base
UNION ALL SELECT 'agg_order_fulfillment' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.gold_sch.agg_order_fulfillment
UNION ALL SELECT 'agg_supplier_performance' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.gold_sch.agg_supplier_performance
UNION ALL SELECT 'agg_inventory_turnover' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.gold_sch.agg_inventory_turnover
UNION ALL SELECT 'agg_shipment_delays' AS table_name, COUNT(*) AS row_count FROM flowbridge_prod_db.gold_sch.agg_shipment_delays;
