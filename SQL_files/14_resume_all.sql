/* ============================================================================
   FILE  : 14_resume_all.sql
   USAGE : Resume DEV and PROD (reverses 11_suspend_all.sql).
   RUN AS: ACCOUNTADMIN
   NOTE  : Warehouses auto-resume when needed, so they are not listed.
   COST  : Credits are used again. Run 11_suspend_all.sql when finished.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;


------------------------------- Dynamic Tables --------------------------------
-- Usage : restart gold refreshes (base table first)

ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_base RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_order_fulfillment RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_supplier_performance RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_inventory_turnover RESUME;
ALTER DYNAMIC TABLE flowbridge_dev_db.gold_sch.agg_shipment_delays RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_base RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_order_fulfillment RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_supplier_performance RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_inventory_turnover RESUME;
ALTER DYNAMIC TABLE flowbridge_prod_db.gold_sch.agg_shipment_delays RESUME;


------------------------------------ Tasks ------------------------------------
-- Usage : restart silver processing

ALTER TASK flowbridge_dev_db.silver_sch.bronze_to_silver_task RESUME;
ALTER TASK flowbridge_dev_db.silver_sch.silver_to_star_task RESUME;
ALTER TASK flowbridge_prod_db.silver_sch.bronze_to_silver_task RESUME;
ALTER TASK flowbridge_prod_db.silver_sch.silver_to_star_task RESUME;


---------------------------------- Snowpipes ----------------------------------
-- Usage : restart automatic file loading

ALTER PIPE flowbridge_dev_db.bronze_sch.supply_chain_pipe SET PIPE_EXECUTION_PAUSED = FALSE;
ALTER PIPE flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod SET PIPE_EXECUTION_PAUSED = FALSE;


------------------------------------ Alerts -----------------------------------
-- Usage : restart failure emails (wakes the warehouse every 5 minutes)

ALTER ALERT flowbridge_dev_db.bronze_sch.pipeline_health_alert RESUME;
ALTER ALERT flowbridge_prod_db.bronze_sch.pipeline_health_alert RESUME;


-------------------------------- Verification ---------------------------------
-- Usage : expect pipes RUNNING, tasks/alerts started, dynamic tables active

SELECT SYSTEM$PIPE_STATUS('flowbridge_dev_db.bronze_sch.supply_chain_pipe');
SELECT SYSTEM$PIPE_STATUS('flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod');
SHOW TASKS IN DATABASE flowbridge_dev_db;
SHOW TASKS IN DATABASE flowbridge_prod_db;
SHOW ALERTS IN DATABASE flowbridge_dev_db;
SHOW ALERTS IN DATABASE flowbridge_prod_db;
SHOW DYNAMIC TABLES IN DATABASE flowbridge_dev_db;
SHOW DYNAMIC TABLES IN DATABASE flowbridge_prod_db;
