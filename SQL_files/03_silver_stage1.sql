/* ============================================================================
   FILE  : 03_silver_stage1.sql
   USAGE : Silver stage 1 (DEV) - validate, clean and flatten raw JSON.
   RUN AS: SYSADMIN
   NEEDS : 02_bronze.sql
   FLOW  : raw_orders -> raw_orders_stream -> stg_orders / dead_letter
   ============================================================================ */

USE ROLE SYSADMIN;
USE DATABASE flowbridge_dev_db;
USE SCHEMA silver_sch;
USE WAREHOUSE flowbridge_pipeline_wh;


------------------------------- Dead Letter Table -----------------------------
-- Usage : keeps rejected records with the reason

CREATE TRANSIENT TABLE IF NOT EXISTS silver_sch.dead_letter (
    raw_data        VARIANT,
    error_reason    STRING,
    file_name       STRING,
    file_row_number NUMBER,
    rejected_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Dead letter table - rejected/bad records from bronze';


-------------------------------- Staging Table --------------------------------
-- Usage : one clean, flat row per order

CREATE TABLE IF NOT EXISTS silver_sch.stg_orders (
    -- Order
    order_id            STRING        COMMENT 'Unique order identifier',
    order_date          TIMESTAMP_NTZ COMMENT 'Order timestamp',
    order_status        STRING        COMMENT 'Current order status',

    -- Customer
    customer_id         STRING        COMMENT 'Customer identifier',
    customer_name       STRING        COMMENT 'Customer name',
    customer_region     STRING        COMMENT 'Customer region',
    customer_segment    STRING        COMMENT 'Customer segment',

    -- Supplier
    supplier_id         STRING        COMMENT 'Supplier identifier',
    supplier_name       STRING        COMMENT 'Supplier name',
    supplier_country    STRING        COMMENT 'Supplier country',
    lead_time_days      NUMBER        COMMENT 'Supplier lead time in days',
    performance_score   FLOAT         COMMENT 'Supplier performance score',

    -- Shipment
    shipment_id         STRING        COMMENT 'Shipment identifier',
    carrier             STRING        COMMENT 'Shipping carrier',
    ship_date           TIMESTAMP_NTZ COMMENT 'Shipment date',
    estimated_delivery  DATE          COMMENT 'Estimated delivery date',
    delay_days          NUMBER        COMMENT 'Number of delay days',

    -- Product
    product_id          STRING        COMMENT 'Product identifier',
    product_name        STRING        COMMENT 'Product name',
    category            STRING        COMMENT 'Product category',
    quantity            NUMBER        COMMENT 'Order quantity',
    unit_price          FLOAT         COMMENT 'Unit price',

    -- Financials
    total_amount        FLOAT         COMMENT 'Total order amount',
    payment_status      STRING        COMMENT 'Payment status',

    -- Warehouse
    warehouse_id        STRING        COMMENT 'Warehouse identifier',
    warehouse_location  STRING        COMMENT 'Warehouse location',
    inventory_level     NUMBER        COMMENT 'Current inventory level',

    -- Metadata
    file_name           STRING        COMMENT 'Source file name',
    file_row_number     NUMBER        COMMENT 'Row number in source file',
    ingested_at         TIMESTAMP_NTZ COMMENT 'When record was ingested',
    transformed_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP() COMMENT 'When record was transformed'
)
COMMENT = 'Silver stage 1 - flattened and cleaned supply chain orders';


------------------------------------ Stream -----------------------------------
-- Usage : tracks new bronze rows that are not processed yet

CREATE STREAM IF NOT EXISTS silver_sch.raw_orders_stream
    ON TABLE flowbridge_dev_db.bronze_sch.raw_orders
    APPEND_ONLY       = TRUE
    SHOW_INITIAL_ROWS = TRUE
    COMMENT           = 'Stream on raw_orders - captures new data for silver processing';


------------------------------- Stored Procedure ------------------------------
-- Usage : bad rows -> dead_letter, clean rows -> MERGE into stg_orders

CREATE OR REPLACE PROCEDURE silver_sch.sp_bronze_to_silver()
    RETURNS STRING
    LANGUAGE SQL
    COMMENT = 'Routes bad records to dead_letter, merges clean records to stg_orders'
AS
$$
BEGIN

    -- Created before the transaction, because DDL commits automatically
    CREATE OR REPLACE TEMPORARY TABLE silver_sch.stream_buffer (
        raw_data        VARIANT,
        file_name       STRING,
        file_row_number NUMBER,
        ingested_at     TIMESTAMP_NTZ,
        error_reason    STRING
    );

    BEGIN TRANSACTION;

    -- 1. Capture new rows and validate them once
    INSERT INTO silver_sch.stream_buffer
        (raw_data, file_name, file_row_number, ingested_at, error_reason)
    SELECT
        s.raw_data,
        s.file_name,
        s.file_row_number,
        s.ingested_at,
        CASE
            -- Order level
            WHEN s.raw_data:order_id::STRING IS NULL
                THEN 'Missing order_id'
            WHEN COALESCE(
                    TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING),
                    TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING, 'DD-MM-YYYY')
                 ) IS NULL
                THEN 'Invalid or missing order_date: ' || COALESCE(s.raw_data:order_date::STRING, 'NULL')
            WHEN COALESCE(UPPER(TRIM(s.raw_data:order_status::STRING)), '') NOT IN
                    ('PENDING', 'PROCESSING', 'SHIPPED', 'IN TRANSIT', 'DELIVERED', 'CANCELLED')
                THEN 'Invalid order_status: ' || COALESCE(s.raw_data:order_status::STRING, 'NULL')

            -- Customer level
            WHEN s.raw_data:customer.customer_id::STRING IS NULL
                THEN 'Missing customer_id'

            -- Supplier level
            WHEN s.raw_data:supplier.supplier_id::STRING IS NULL
                THEN 'Missing supplier_id'
            WHEN TRY_TO_DOUBLE(s.raw_data:supplier.performance_score::STRING) > 100
              OR TRY_TO_DOUBLE(s.raw_data:supplier.performance_score::STRING) < 0
                THEN 'Invalid performance_score (must be 0-100): ' || s.raw_data:supplier.performance_score::STRING
            WHEN TRY_TO_NUMBER(s.raw_data:supplier.lead_time_days::STRING) < 0
                THEN 'Invalid lead_time_days < 0: ' || s.raw_data:supplier.lead_time_days::STRING

            -- Product level
            WHEN s.raw_data:items[0].product_id::STRING IS NULL
                THEN 'Missing product_id'
            WHEN COALESCE(TRY_TO_NUMBER(s.raw_data:items[0].quantity::STRING), 0) <= 0
                THEN 'Invalid quantity: ' || COALESCE(s.raw_data:items[0].quantity::STRING, 'NULL')
            WHEN COALESCE(TRY_TO_DOUBLE(s.raw_data:items[0].unit_price::STRING), -1) < 0
                THEN 'Invalid unit_price: ' || COALESCE(s.raw_data:items[0].unit_price::STRING, 'NULL')

            -- Financial level
            WHEN COALESCE(TRY_TO_DOUBLE(s.raw_data:financials.total_amount::STRING), -1) < 0
                THEN 'Invalid total_amount: ' || COALESCE(s.raw_data:financials.total_amount::STRING, 'NULL')

            -- Warehouse level
            WHEN TRY_TO_NUMBER(s.raw_data:warehouse.inventory_level::STRING) < 0
                THEN 'Invalid inventory_level < 0: ' || s.raw_data:warehouse.inventory_level::STRING
        END AS error_reason
    FROM silver_sch.raw_orders_stream AS s
    WHERE s.METADATA$ACTION = 'INSERT';


    -- 2. Bad records go to dead_letter
    INSERT INTO silver_sch.dead_letter (raw_data, error_reason, file_name, file_row_number)
    SELECT raw_data, error_reason, file_name, file_row_number
    FROM silver_sch.stream_buffer
    WHERE error_reason IS NOT NULL;


    -- 3. Clean records are merged into stg_orders
    MERGE INTO silver_sch.stg_orders AS tgt
    USING (
        SELECT
            -- Order
            UPPER(TRIM(s.raw_data:order_id::STRING))     AS order_id,
            COALESCE(
                TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING),
                TRY_TO_TIMESTAMP_NTZ(s.raw_data:order_date::STRING, 'DD-MM-YYYY')
            )                                            AS order_date,
            UPPER(TRIM(s.raw_data:order_status::STRING)) AS order_status,

            -- Customer
            UPPER(TRIM(s.raw_data:customer.customer_id::STRING))                        AS customer_id,
            COALESCE(UPPER(TRIM(s.raw_data:customer.customer_name::STRING)), 'UNKNOWN') AS customer_name,
            COALESCE(UPPER(TRIM(s.raw_data:customer.region::STRING)), 'UNKNOWN')        AS customer_region,
            COALESCE(UPPER(TRIM(s.raw_data:customer.segment::STRING)), 'UNKNOWN')       AS customer_segment,

            -- Supplier
            UPPER(TRIM(s.raw_data:supplier.supplier_id::STRING))                        AS supplier_id,
            COALESCE(UPPER(TRIM(s.raw_data:supplier.supplier_name::STRING)), 'UNKNOWN') AS supplier_name,
            COALESCE(UPPER(TRIM(s.raw_data:supplier.country::STRING)), 'UNKNOWN')       AS supplier_country,
            COALESCE(TRY_TO_NUMBER(s.raw_data:supplier.lead_time_days::STRING), 0)      AS lead_time_days,
            COALESCE(TRY_TO_DOUBLE(s.raw_data:supplier.performance_score::STRING), 0)   AS performance_score,

            -- Shipment
            COALESCE(UPPER(TRIM(s.raw_data:shipment.shipment_id::STRING)), 'UNKNOWN')   AS shipment_id,
            COALESCE(UPPER(TRIM(s.raw_data:shipment.carrier::STRING)), 'UNKNOWN')       AS carrier,
            TRY_TO_TIMESTAMP_NTZ(s.raw_data:shipment.ship_date::STRING)                 AS ship_date,
            TRY_TO_DATE(s.raw_data:shipment.estimated_delivery::STRING)                 AS estimated_delivery,
            GREATEST(COALESCE(TRY_TO_NUMBER(s.raw_data:shipment.delay_days::STRING), 0), 0) AS delay_days,

            -- Product (first array element)
            UPPER(TRIM(s.raw_data:items[0].product_id::STRING))                         AS product_id,
            COALESCE(UPPER(TRIM(s.raw_data:items[0].product_name::STRING)), 'UNKNOWN')  AS product_name,
            COALESCE(UPPER(TRIM(s.raw_data:items[0].category::STRING)), 'UNKNOWN')      AS category,
            TRY_TO_NUMBER(s.raw_data:items[0].quantity::STRING)                         AS quantity,
            TRY_TO_DOUBLE(s.raw_data:items[0].unit_price::STRING)                       AS unit_price,

            -- Financials
            TRY_TO_DOUBLE(s.raw_data:financials.total_amount::STRING)                      AS total_amount,
            COALESCE(UPPER(TRIM(s.raw_data:financials.payment_status::STRING)), 'UNKNOWN') AS payment_status,

            -- Warehouse
            COALESCE(UPPER(TRIM(s.raw_data:warehouse.warehouse_id::STRING)), 'UNKNOWN')       AS warehouse_id,
            COALESCE(UPPER(TRIM(s.raw_data:warehouse.warehouse_location::STRING)), 'UNKNOWN') AS warehouse_location,
            COALESCE(TRY_TO_NUMBER(s.raw_data:warehouse.inventory_level::STRING), 0)          AS inventory_level,

            -- Metadata
            s.file_name,
            s.file_row_number,
            s.ingested_at
        FROM silver_sch.stream_buffer AS s
        WHERE s.error_reason IS NULL
        -- Keep only the latest row per order
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY UPPER(TRIM(s.raw_data:order_id::STRING))
            ORDER BY s.ingested_at DESC, s.file_row_number DESC
        ) = 1
    ) AS src
    ON tgt.order_id = src.order_id

    -- Latest version of an order replaces every business column
    WHEN MATCHED THEN UPDATE SET
        tgt.order_date         = src.order_date,
        tgt.order_status       = src.order_status,
        tgt.customer_id        = src.customer_id,
        tgt.customer_name      = src.customer_name,
        tgt.customer_region    = src.customer_region,
        tgt.customer_segment   = src.customer_segment,
        tgt.supplier_id        = src.supplier_id,
        tgt.supplier_name      = src.supplier_name,
        tgt.supplier_country   = src.supplier_country,
        tgt.lead_time_days     = src.lead_time_days,
        tgt.performance_score  = src.performance_score,
        tgt.shipment_id        = src.shipment_id,
        tgt.carrier            = src.carrier,
        tgt.ship_date          = src.ship_date,
        tgt.estimated_delivery = src.estimated_delivery,
        tgt.delay_days         = src.delay_days,
        tgt.product_id         = src.product_id,
        tgt.product_name       = src.product_name,
        tgt.category           = src.category,
        tgt.quantity           = src.quantity,
        tgt.unit_price         = src.unit_price,
        tgt.total_amount       = src.total_amount,
        tgt.payment_status     = src.payment_status,
        tgt.warehouse_id       = src.warehouse_id,
        tgt.warehouse_location = src.warehouse_location,
        tgt.inventory_level    = src.inventory_level,
        tgt.file_name          = src.file_name,
        tgt.file_row_number    = src.file_row_number,
        tgt.ingested_at        = src.ingested_at,
        tgt.transformed_at     = CURRENT_TIMESTAMP()

    WHEN NOT MATCHED THEN INSERT (
        order_id, order_date, order_status,
        customer_id, customer_name, customer_region, customer_segment,
        supplier_id, supplier_name, supplier_country, lead_time_days, performance_score,
        shipment_id, carrier, ship_date, estimated_delivery, delay_days,
        product_id, product_name, category, quantity, unit_price,
        total_amount, payment_status,
        warehouse_id, warehouse_location, inventory_level,
        file_name, file_row_number, ingested_at
    ) VALUES (
        src.order_id, src.order_date, src.order_status,
        src.customer_id, src.customer_name, src.customer_region, src.customer_segment,
        src.supplier_id, src.supplier_name, src.supplier_country, src.lead_time_days, src.performance_score,
        src.shipment_id, src.carrier, src.ship_date, src.estimated_delivery, src.delay_days,
        src.product_id, src.product_name, src.category, src.quantity, src.unit_price,
        src.total_amount, src.payment_status,
        src.warehouse_id, src.warehouse_location, src.inventory_level,
        src.file_name, src.file_row_number, src.ingested_at
    );

    COMMIT;

    DROP TABLE IF EXISTS silver_sch.stream_buffer;

    RETURN 'sp_bronze_to_silver completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;


------------------------------------- Task ------------------------------------
-- Usage : run the procedure every minute, only when the stream has data

CREATE OR REPLACE TASK silver_sch.bronze_to_silver_task
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE  = '1 MINUTE'
    COMMENT   = 'Calls sp_bronze_to_silver when the raw orders stream has data'
    WHEN SYSTEM$STREAM_HAS_DATA('silver_sch.raw_orders_stream')
AS
    CALL silver_sch.sp_bronze_to_silver();

ALTER TASK silver_sch.bronze_to_silver_task RESUME;


-------------------------------- Verification ---------------------------------
-- Usage : check objects and rejected rows

SHOW TABLES IN SCHEMA silver_sch;

SELECT * FROM silver_sch.dead_letter LIMIT 100;
