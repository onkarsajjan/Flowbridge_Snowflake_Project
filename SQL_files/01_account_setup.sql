/* ============================================================================
   FILE  : 01_account_setup.sql
   USAGE : One-time account setup (databases, schemas, warehouses, monitors,
           grants, Azure integrations).
   RUN AS: ACCOUNTADMIN
   NOTE  : After this file, complete the Azure consent steps in setup.md
           BEFORE running 02_bronze.sql.
   ============================================================================ */

USE ROLE ACCOUNTADMIN;


---------------------------------- Databases ----------------------------------
-- Usage : one database for DEV and one for PROD

CREATE DATABASE IF NOT EXISTS flowbridge_dev_db
    COMMENT = 'Flowbridge Supply Chain - development database';

CREATE DATABASE IF NOT EXISTS flowbridge_prod_db
    COMMENT = 'Flowbridge Supply Chain - production database';


--------------------------------- DEV Schemas ---------------------------------
-- Usage : medallion layers for development

CREATE SCHEMA IF NOT EXISTS flowbridge_dev_db.bronze_sch
    COMMENT = 'Raw ingestion layer';

CREATE SCHEMA IF NOT EXISTS flowbridge_dev_db.silver_sch
    COMMENT = 'Transformation layer';

CREATE SCHEMA IF NOT EXISTS flowbridge_dev_db.gold_sch
    COMMENT = 'Aggregation layer';

CREATE SCHEMA IF NOT EXISTS flowbridge_dev_db.serving_sch
    COMMENT = 'Serving layer';


--------------------------------- PROD Schemas --------------------------------
-- Usage : empty PROD layers (filled later by 08_dev_to_prod.sql)

CREATE SCHEMA IF NOT EXISTS flowbridge_prod_db.bronze_sch
    COMMENT = 'Raw ingestion layer';

CREATE SCHEMA IF NOT EXISTS flowbridge_prod_db.silver_sch
    COMMENT = 'Transformation layer';

CREATE SCHEMA IF NOT EXISTS flowbridge_prod_db.gold_sch
    COMMENT = 'Aggregation layer';

CREATE SCHEMA IF NOT EXISTS flowbridge_prod_db.serving_sch
    COMMENT = 'Serving layer';


---------------------------------- Warehouses ---------------------------------
-- Usage : pipeline = ingestion + transformation
--         analytics = Streamlit + data sharing

CREATE WAREHOUSE IF NOT EXISTS flowbridge_pipeline_wh
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND   = 60
    AUTO_RESUME    = TRUE
    COMMENT        = 'Pipeline workloads - ingestion + transformation';

CREATE WAREHOUSE IF NOT EXISTS flowbridge_analytics_wh
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND   = 60
    AUTO_RESUME    = TRUE
    COMMENT        = 'Analytics workloads - Streamlit + data sharing';


------------------------------ Resource Monitors ------------------------------
-- Usage : cap each warehouse at 20 credits per month

CREATE RESOURCE MONITOR IF NOT EXISTS flowbridge_pipeline_rm
    WITH
        CREDIT_QUOTA    = 20
        FREQUENCY       = MONTHLY
        START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 75  PERCENT DO NOTIFY
        ON 90  PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND;

CREATE RESOURCE MONITOR IF NOT EXISTS flowbridge_analytics_rm
    WITH
        CREDIT_QUOTA    = 20
        FREQUENCY       = MONTHLY
        START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 75  PERCENT DO NOTIFY
        ON 90  PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND;

ALTER WAREHOUSE flowbridge_pipeline_wh
    SET RESOURCE_MONITOR = flowbridge_pipeline_rm;

ALTER WAREHOUSE flowbridge_analytics_wh
    SET RESOURCE_MONITOR = flowbridge_analytics_rm;


------------------------------------ Grants -----------------------------------
-- Usage : let SYSADMIN build and run the project

GRANT EXECUTE TASK ON ACCOUNT TO ROLE SYSADMIN;

GRANT USAGE ON WAREHOUSE flowbridge_pipeline_wh  TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE flowbridge_analytics_wh TO ROLE SYSADMIN;

GRANT ALL PRIVILEGES ON DATABASE flowbridge_dev_db  TO ROLE SYSADMIN;
GRANT ALL PRIVILEGES ON DATABASE flowbridge_prod_db TO ROLE SYSADMIN;

GRANT ALL PRIVILEGES ON ALL SCHEMAS IN DATABASE flowbridge_dev_db  TO ROLE SYSADMIN;
GRANT ALL PRIVILEGES ON ALL SCHEMAS IN DATABASE flowbridge_prod_db TO ROLE SYSADMIN;


----------------------------- Storage Integration -----------------------------
-- Usage : lets Snowflake read the ADLS Gen2 containers (no keys needed)

CREATE STORAGE INTEGRATION IF NOT EXISTS flowbridge_adls_integration
    TYPE             = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'AZURE'
    ENABLED          = TRUE
    AZURE_TENANT_ID  = 'e265df5c-0bff-4eb8-a20a-d93c461f19a9'
    STORAGE_ALLOWED_LOCATIONS = (
        'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-dev/',
        'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-prod/'
    );

-- Copy AZURE_CONSENT_URL and AZURE_MULTI_TENANT_APP_NAME from the output
DESC STORAGE INTEGRATION flowbridge_adls_integration;

GRANT USAGE ON INTEGRATION flowbridge_adls_integration TO ROLE SYSADMIN;


--------------------------- Notification Integration --------------------------
-- Usage : lets Snowpipe read "new file" events from the Azure storage queue

CREATE NOTIFICATION INTEGRATION IF NOT EXISTS flowbridge_azure_notification_int
    ENABLED                         = TRUE
    TYPE                            = QUEUE
    NOTIFICATION_PROVIDER           = AZURE_STORAGE_QUEUE
    AZURE_STORAGE_QUEUE_PRIMARY_URI = 'https://flowbridgeprojectadls2.queue.core.windows.net/flowbridge-supply-chain-queue'
    AZURE_TENANT_ID                 = 'e265df5c-0bff-4eb8-a20a-d93c461f19a9';

-- Copy AZURE_CONSENT_URL and AZURE_MULTI_TENANT_APP_NAME from the output
DESC NOTIFICATION INTEGRATION flowbridge_azure_notification_int;

GRANT USAGE ON INTEGRATION flowbridge_azure_notification_int TO ROLE SYSADMIN;
