/* ============================================================================
   FILE  : 02_bronze.sql
   USAGE : Bronze layer (DEV) - file format, stage, raw table and Snowpipe.
   RUN AS: SYSADMIN
   NEEDS : 01_account_setup.sql + Azure consent and role assignments
   ============================================================================ */

USE ROLE SYSADMIN;
USE DATABASE flowbridge_dev_db;
USE SCHEMA bronze_sch;
USE WAREHOUSE flowbridge_pipeline_wh;


--------------------------------- File Format ---------------------------------
-- Usage : read JSON arrays, one row per order

CREATE FILE FORMAT IF NOT EXISTS bronze_sch.json_file_format
    TYPE              = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
    COMMENT           = 'JSON file format for Flowbridge project';

DESCRIBE FILE FORMAT bronze_sch.json_file_format;


-------------------------------- External Stage -------------------------------
-- Usage : points to the DEV container in ADLS Gen2

CREATE STAGE IF NOT EXISTS bronze_sch.adls_raw_stage
    URL                 = 'azure://flowbridgeprojectadls2.blob.core.windows.net/supply-chain-raw-dev/'
    STORAGE_INTEGRATION = flowbridge_adls_integration
    FILE_FORMAT         = bronze_sch.json_file_format
    COMMENT             = 'External stage - ADLS Gen2 DEV container';

LIST @bronze_sch.adls_raw_stage;


---------------------------------- Raw Table ----------------------------------
-- Usage : stores every record exactly as received

CREATE TRANSIENT TABLE IF NOT EXISTS bronze_sch.raw_orders (
    raw_data        VARIANT,
    ingested_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    file_name       STRING,
    file_row_number NUMBER,
    load_id         STRING DEFAULT UUID_STRING()
)
COMMENT = 'Bronze layer - raw JSON supply chain orders for Flowbridge';


----------------------------------- Snowpipe ----------------------------------
-- Usage : auto-load new JSON files from the DEV container

CREATE PIPE IF NOT EXISTS bronze_sch.supply_chain_pipe
    AUTO_INGEST = TRUE
    INTEGRATION = 'FLOWBRIDGE_AZURE_NOTIFICATION_INT'
    COMMENT     = 'Snowpipe - auto ingest JSON files from ADLS Gen2'
AS
COPY INTO bronze_sch.raw_orders (raw_data, file_name, file_row_number)
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @bronze_sch.adls_raw_stage
)
FILE_FORMAT = (FORMAT_NAME = 'bronze_sch.json_file_format');

-- Load files that were uploaded before the pipe existed (last 7 days)
ALTER PIPE bronze_sch.supply_chain_pipe REFRESH;


-------------------------------- Verification ---------------------------------
-- Usage : confirm the pipe is running and data is arriving

SELECT SYSTEM$PIPE_STATUS('bronze_sch.supply_chain_pipe');

SELECT * FROM bronze_sch.raw_orders LIMIT 100;

SELECT *
FROM TABLE(information_schema.copy_history(
    TABLE_NAME => 'RAW_ORDERS',
    START_TIME => DATEADD(HOUR, -1, CURRENT_TIMESTAMP())
));
