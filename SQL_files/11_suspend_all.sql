/* ============================================================================
   FILE  : 11_suspend_all.sql
   USAGE : Stop everything in this project that can consume compute credits.
   RUN AS: ACCOUNTADMIN
   SAFE  : Nothing is dropped or deleted. Undo with 09_resume_and_verify.sql.
   TIP   : Stop generate_data.py (Ctrl+C) and close the Streamlit tab first.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;


---------------------------------- 1. Alerts ----------------------------------
-- Usage : they wake the warehouse every 5 minutes

ALTER ALERT IF EXISTS flowbridge_dev_db.bronze_sch.pipeline_health_alert SUSPEND;
ALTER ALERT IF EXISTS flowbridge_prod_db.bronze_sch.pipeline_health_alert SUSPEND;

--------------------------------- 2. Snowpipes --------------------------------
-- Usage : stop automatic file loading

ALTER PIPE IF EXISTS flowbridge_dev_db.bronze_sch.supply_chain_pipe      SET PIPE_EXECUTION_PAUSED = TRUE;
ALTER PIPE IF EXISTS flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod SET PIPE_EXECUTION_PAUSED = TRUE;

----------------------------------- 3. Tasks ----------------------------------
-- Usage : stop silver processing

ALTER TASK IF EXISTS flowbridge_dev_db.silver_sch.bronze_to_silver_task SUSPEND;
ALTER TASK IF EXISTS flowbridge_dev_db.silver_sch.silver_to_star_task SUSPEND;
ALTER TASK IF EXISTS flowbridge_prod_db.silver_sch.bronze_to_silver_task SUSPEND;
ALTER TASK IF EXISTS flowbridge_prod_db.silver_sch.silver_to_star_task SUSPEND;

------------------------------ 4. Dynamic Tables ------------------------------
-- Usage : stop gold refreshes

ALTER DYNAMIC TABLE IF EXISTS flowbridge_dev_db.gold_sch.agg_base SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_dev_db.gold_sch.agg_inventory_turnover SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_dev_db.gold_sch.agg_order_fulfillment SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_dev_db.gold_sch.agg_shipment_delays SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_dev_db.gold_sch.agg_supplier_performance SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_prod_db.gold_sch.agg_base SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_prod_db.gold_sch.agg_inventory_turnover SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_prod_db.gold_sch.agg_order_fulfillment SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_prod_db.gold_sch.agg_shipment_delays SUSPEND;
ALTER DYNAMIC TABLE IF EXISTS flowbridge_prod_db.gold_sch.agg_supplier_performance SUSPEND;

-------------------------------- 5. Warehouses --------------------------------
-- Usage : stop compute now (a message is returned if already suspended)

EXECUTE IMMEDIATE $$
BEGIN
    ALTER WAREHOUSE flowbridge_pipeline_wh SUSPEND;
    RETURN 'flowbridge_pipeline_wh suspended';
EXCEPTION
    WHEN OTHER THEN
        RETURN 'flowbridge_pipeline_wh: ' || SQLERRM;
END;
$$;

EXECUTE IMMEDIATE $$
BEGIN
    ALTER WAREHOUSE flowbridge_analytics_wh SUSPEND;
    RETURN 'flowbridge_analytics_wh suspended';
EXCEPTION
    WHEN OTHER THEN
        RETURN 'flowbridge_analytics_wh: ' || SQLERRM;
END;
$$;

---------------------------------- 6. Confirm ---------------------------------
-- Usage : expect: suspended / paused everywhere

SHOW WAREHOUSES LIKE 'FLOWBRIDGE%';
SHOW TASKS IN DATABASE flowbridge_dev_db;
SHOW TASKS IN DATABASE flowbridge_prod_db;
SHOW ALERTS IN DATABASE flowbridge_dev_db;
SHOW ALERTS IN DATABASE flowbridge_prod_db;
SHOW DYNAMIC TABLES IN DATABASE flowbridge_dev_db;
SHOW DYNAMIC TABLES IN DATABASE flowbridge_prod_db;
SELECT SYSTEM$PIPE_STATUS('flowbridge_dev_db.bronze_sch.supply_chain_pipe');
SELECT SYSTEM$PIPE_STATUS('flowbridge_prod_db.bronze_sch.supply_chain_pipe_prod');

-- The reader account has its own warehouse: see 12_reader_account.sql
