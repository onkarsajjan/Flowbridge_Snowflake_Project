/* ============================================================================
   FILE  : 12_reader_account.sql
   USAGE : Partner-side setup so the shared views can be queried.
   RUN AS: ACCOUNTADMIN, logged in to the READER account (not your main one)
   NEEDS : 08_dev_to_prod.sql (share + reader account)
   FIRST : Replace <PROVIDER_ORG> and <PROVIDER_ACCOUNT>. Get them by running
           this in your MAIN account:
           SELECT CURRENT_ORGANIZATION_NAME(), CURRENT_ACCOUNT_NAME();
   ============================================================================ */

USE ROLE ACCOUNTADMIN;


------------------------------- Shared Database -------------------------------
-- Usage : mount the share as a read-only database

SHOW SHARES;

CREATE DATABASE IF NOT EXISTS flowbridge_shared_db
    FROM SHARE <PROVIDER_ORG>.<PROVIDER_ACCOUNT>.flowbridge_prod_share;


------------------------------ Partner Warehouse ------------------------------
-- Usage : small, capped compute (credits are billed to the provider)

CREATE RESOURCE MONITOR IF NOT EXISTS flowbridge_reader_rm
    WITH
        CREDIT_QUOTA    = 5
        FREQUENCY       = MONTHLY
        START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 100 PERCENT DO SUSPEND;

CREATE WAREHOUSE IF NOT EXISTS flowbridge_reader_wh
    WAREHOUSE_SIZE      = 'X-SMALL'
    AUTO_SUSPEND        = 60
    AUTO_RESUME         = TRUE
    INITIALLY_SUSPENDED = TRUE;

ALTER WAREHOUSE flowbridge_reader_wh
    SET RESOURCE_MONITOR = flowbridge_reader_rm;


-------------------------------- Verification ---------------------------------
-- Usage : query the shared views

USE WAREHOUSE flowbridge_reader_wh;

SELECT * FROM flowbridge_shared_db.serving_sch.vw_order_fulfillment;
SELECT * FROM flowbridge_shared_db.serving_sch.vw_supplier_performance;
SELECT * FROM flowbridge_shared_db.serving_sch.vw_inventory_turnover;
SELECT * FROM flowbridge_shared_db.serving_sch.vw_shipment_delays;


----------------------------------- Suspend -----------------------------------
-- Usage : run after the demo (errors harmlessly if already suspended)

ALTER WAREHOUSE flowbridge_reader_wh SUSPEND;
