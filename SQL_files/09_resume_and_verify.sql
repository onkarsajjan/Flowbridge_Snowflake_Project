/* ============================================================================
   FILE  : 09_resume_and_verify.sql
   USAGE : Restart PROD before a demo (reverses 11_suspend_all.sql), then verify.
   RUN AS: SYSADMIN / ACCOUNTADMIN (the script switches roles)
   NEEDS : 08_dev_to_prod.sql completed once
   ============================================================================ */

USE ROLE SYSADMIN;
USE WAREHOUSE flowbridge_pipeline_wh;


--------------------------------- Resume Pipe ---------------------------------
-- Usage : start loading PROD files again

ALTER PIPE flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod SET PIPE_EXECUTION_PAUSED = FALSE;

-- Only if the pipe was paused for MORE THAN 14 DAYS, run this instead:
-- SELECT SYSTEM$PIPE_FORCE_RESUME('flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod', 'staleness_check_override');

SELECT SYSTEM$PIPE_STATUS('flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod');

--------------------------------- Resume Tasks --------------------------------
-- Usage : start silver processing

ALTER TASK flowbridge_prod_db.silver_sch.bronze_to_silver_task RESUME;
ALTER TASK flowbridge_prod_db.silver_sch.silver_to_star_task RESUME;

SHOW TASKS IN DATABASE flowbridge_prod_db;

--------------------------------- Resume Alert --------------------------------
-- Usage : start failure emails

USE ROLE ACCOUNTADMIN;
ALTER ALERT flowbridge_prod_db.bronze_sch.pipeline_health_alert RESUME;

SHOW ALERTS IN DATABASE flowbridge_prod_db;

---------------------------- Resume Dynamic Tables ----------------------------
-- Usage : start gold refreshes

USE ROLE SYSADMIN;

ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_base RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_inventory_turnover RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_order_fulfillment RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_shipment_delays RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_supplier_performance RESUME;

---------------------------- Resume DEV (optional) ----------------------------
-- Usage : remove the leading dashes only if you also demo DEV

-- ALTER PIPE flowbridge_dev_db.bronze_sch.supply_chain_pipe SET PIPE_EXECUTION_PAUSED = FALSE;
-- ALTER TASK flowbridge_dev_db.silver_sch.bronze_to_silver_task RESUME;
-- ALTER TASK flowbridge_dev_db.silver_sch.silver_to_star_task RESUME;
-- ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_base RESUME;
-- ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_inventory_turnover RESUME;
-- ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_order_fulfillment RESUME;
-- ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_shipment_delays RESUME;
-- ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_supplier_performance RESUME;

------------------------------ Verify Row Counts ------------------------------
-- Usage : quick health check of every PROD table

SELECT 'RAW_ORDERS' AS tbl, COUNT(*) AS cnt FROM flowbridge_prod_db.bronze_sch.raw_orders
UNION ALL SELECT 'STG_ORDERS', COUNT(*) FROM flowbridge_prod_db.silver_sch.stg_orders
UNION ALL SELECT 'DIM_CUSTOMER', COUNT(*) FROM flowbridge_prod_db.silver_sch.dim_customer
UNION ALL SELECT 'DIM_PRODUCT', COUNT(*) FROM flowbridge_prod_db.silver_sch.dim_product
UNION ALL SELECT 'DIM_SHIPMENT', COUNT(*) FROM flowbridge_prod_db.silver_sch.dim_shipment
UNION ALL SELECT 'DIM_SUPPLIER', COUNT(*) FROM flowbridge_prod_db.silver_sch.dim_supplier
UNION ALL SELECT 'DIM_WAREHOUSE', COUNT(*) FROM flowbridge_prod_db.silver_sch.dim_warehouse
UNION ALL SELECT 'FACT_ORDERS', COUNT(*) FROM flowbridge_prod_db.silver_sch.fact_orders
UNION ALL SELECT 'DEAD_LETTER', COUNT(*) FROM flowbridge_prod_db.silver_sch.dead_letter
UNION ALL SELECT 'AGG_BASE', COUNT(*) FROM flowbridge_prod_db.gold_sch.agg_base
UNION ALL SELECT 'AGG_INVENTORY_TURNOVER', COUNT(*) FROM flowbridge_prod_db.gold_sch.agg_inventory_turnover
UNION ALL SELECT 'AGG_ORDER_FULFILLMENT', COUNT(*) FROM flowbridge_prod_db.gold_sch.agg_order_fulfillment
UNION ALL SELECT 'AGG_SHIPMENT_DELAYS', COUNT(*) FROM flowbridge_prod_db.gold_sch.agg_shipment_delays
UNION ALL SELECT 'AGG_SUPPLIER_PERFORMANCE', COUNT(*) FROM flowbridge_prod_db.gold_sch.agg_supplier_performance;

----------------------------- Verify Secure Views -----------------------------
-- Usage : what the partner sees

SELECT * FROM flowbridge_prod_db.serving_sch.vw_order_fulfillment;
SELECT * FROM flowbridge_prod_db.serving_sch.vw_inventory_turnover;
SELECT * FROM flowbridge_prod_db.serving_sch.vw_shipment_delays;
SELECT * FROM flowbridge_prod_db.serving_sch.vw_supplier_performance;
