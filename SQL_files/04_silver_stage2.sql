/* ============================================================================
   FILE  : 04_silver_stage2.sql
   USAGE : Silver stage 2 (DEV) - build the star schema.
   RUN AS: SYSADMIN
   NEEDS : 03_silver_stage1.sql
   FLOW  : stg_orders -> stg_orders_stream -> 5 dimensions + fact_orders
   ============================================================================ */

USE ROLE SYSADMIN;
USE DATABASE flowbridge_dev_db;
USE SCHEMA silver_sch;
USE WAREHOUSE flowbridge_pipeline_wh;


---------------------------------- Sequences ----------------------------------
-- Usage : surrogate keys for dimensions and fact

CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_customer_sk_seq START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_product_sk_seq START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_supplier_sk_seq START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_warehouse_sk_seq START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS silver_sch.dim_shipment_sk_seq START = 1 INCREMENT = 1;
CREATE SEQUENCE IF NOT EXISTS silver_sch.fact_orders_sk_seq START = 1 INCREMENT = 1;

------------------------------- Dimension Tables ------------------------------
-- Usage : descriptive attributes (SCD Type 1)

CREATE TABLE IF NOT EXISTS silver_sch.dim_customer (
    customer_sk       NUMBER DEFAULT silver_sch.dim_customer_sk_seq.NEXTVAL,
    customer_id       STRING NOT NULL,
    customer_name     STRING NOT NULL,
    customer_region   STRING NOT NULL,
    customer_segment  STRING NOT NULL,
    is_active         BOOLEAN DEFAULT TRUE,
    created_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Customer dimension for star schema';

CREATE TABLE IF NOT EXISTS silver_sch.dim_product (
    product_sk    NUMBER DEFAULT silver_sch.dim_product_sk_seq.NEXTVAL,
    product_id    STRING NOT NULL,
    product_name  STRING NOT NULL,
    category      STRING NOT NULL,
    unit_price    FLOAT NOT NULL,
    is_active     BOOLEAN DEFAULT TRUE,
    created_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Product dimension for star schema';

CREATE TABLE IF NOT EXISTS silver_sch.dim_supplier (
    supplier_sk        NUMBER DEFAULT silver_sch.dim_supplier_sk_seq.NEXTVAL,
    supplier_id        STRING NOT NULL,
    supplier_name      STRING NOT NULL,
    supplier_country   STRING NOT NULL,
    lead_time_days     NUMBER NOT NULL,
    performance_score  FLOAT NOT NULL,
    is_active          BOOLEAN DEFAULT TRUE,
    created_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Supplier dimension for star schema';

CREATE TABLE IF NOT EXISTS silver_sch.dim_warehouse (
    warehouse_sk        NUMBER DEFAULT silver_sch.dim_warehouse_sk_seq.NEXTVAL,
    warehouse_id        STRING NOT NULL,
    warehouse_location  STRING NOT NULL,
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Warehouse dimension for star schema';

CREATE TABLE IF NOT EXISTS silver_sch.dim_shipment (
    shipment_sk         NUMBER DEFAULT silver_sch.dim_shipment_sk_seq.NEXTVAL,
    shipment_id         STRING NOT NULL,
    carrier             STRING NOT NULL,
    ship_date           TIMESTAMP_NTZ,
    estimated_delivery  DATE,
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Shipment dimension for star schema';

---------------------------------- Fact Table ---------------------------------
-- Usage : one row per order, 5 dimension keys + measures

CREATE TABLE IF NOT EXISTS silver_sch.fact_orders (
    order_sk         NUMBER DEFAULT silver_sch.fact_orders_sk_seq.NEXTVAL,
    order_id         STRING NOT NULL,
    customer_sk      NUMBER NOT NULL,
    product_sk       NUMBER NOT NULL,
    supplier_sk      NUMBER NOT NULL,
    warehouse_sk     NUMBER NOT NULL,
    shipment_sk      NUMBER NOT NULL,
    order_date       TIMESTAMP_NTZ NOT NULL,
    order_status     STRING NOT NULL,
    payment_status   STRING NOT NULL,
    quantity         NUMBER NOT NULL,
    unit_price       FLOAT NOT NULL,
    total_amount     FLOAT NOT NULL,
    delay_days       NUMBER NOT NULL,
    inventory_level  NUMBER NOT NULL,
    created_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    updated_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    ingested_at      TIMESTAMP_NTZ
)
COMMENT = 'Fact table - one row per order. 5 dim FKs and measures';

------------------------------------ Stream -----------------------------------
-- Usage : tracks new and changed rows in stg_orders

CREATE STREAM IF NOT EXISTS silver_sch.stg_orders_stream
    ON TABLE silver_sch.stg_orders
    SHOW_INITIAL_ROWS = TRUE
    COMMENT           = 'Stream on stg_orders';

------------------------------- Stored Procedure ------------------------------
-- Usage : load dimensions first, then fact_orders

CREATE OR REPLACE PROCEDURE silver_sch.sp_silver_to_star()
    RETURNS STRING
    LANGUAGE SQL
    COMMENT = 'Loads dimensions and fact_orders from stg_orders'
AS
$$
BEGIN

    -- Created before the transaction, because DDL commits automatically
    CREATE OR REPLACE TEMPORARY TABLE silver_sch.tmp_stream_data
        LIKE silver_sch.stg_orders;

    BEGIN TRANSACTION;

    -- Part 1: capture new and changed rows
    INSERT INTO silver_sch.tmp_stream_data (
        order_id, order_date, order_status,
        customer_id, customer_name, customer_region, customer_segment,
        supplier_id, supplier_name, supplier_country, lead_time_days, performance_score,
        shipment_id, carrier, ship_date, estimated_delivery, delay_days,
        product_id, product_name, category, quantity, unit_price,
        total_amount, payment_status,
        warehouse_id, warehouse_location, inventory_level,
        ingested_at
    )
    SELECT
        order_id, order_date, order_status,
        customer_id, customer_name, customer_region, customer_segment,
        supplier_id, supplier_name, supplier_country, lead_time_days, performance_score,
        shipment_id, carrier, ship_date, estimated_delivery, delay_days,
        product_id, product_name, category, quantity, unit_price,
        total_amount, payment_status,
        warehouse_id, warehouse_location, inventory_level,
        ingested_at
    FROM silver_sch.stg_orders_stream
    WHERE METADATA$ACTION = 'INSERT';


    -- Part 2: dim_customer (SCD1)
    MERGE INTO silver_sch.dim_customer AS tgt
    USING (
        SELECT
            UPPER(customer_id)      AS customer_id,
            UPPER(customer_name)    AS customer_name,
            UPPER(customer_region)  AS customer_region,
            UPPER(customer_segment) AS customer_segment
        FROM silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(customer_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.customer_id = src.customer_id
    WHEN MATCHED THEN UPDATE SET
        tgt.customer_name    = src.customer_name,
        tgt.customer_region  = src.customer_region,
        tgt.customer_segment = src.customer_segment,
        tgt.is_active        = TRUE,
        tgt.updated_at       = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (customer_id, customer_name, customer_region, customer_segment)
    VALUES
        (src.customer_id, src.customer_name, src.customer_region, src.customer_segment);


    -- Part 3: dim_product (SCD1)
    MERGE INTO silver_sch.dim_product AS tgt
    USING (
        SELECT
            UPPER(product_id)   AS product_id,
            UPPER(product_name) AS product_name,
            UPPER(category)     AS category,
            unit_price
        FROM silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(product_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.product_id = src.product_id
    WHEN MATCHED THEN UPDATE SET
        tgt.product_name = src.product_name,
        tgt.category     = src.category,
        tgt.unit_price   = src.unit_price,
        tgt.is_active    = TRUE,
        tgt.updated_at   = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (product_id, product_name, category, unit_price)
    VALUES
        (src.product_id, src.product_name, src.category, src.unit_price);


    -- Part 4: dim_supplier (SCD1)
    MERGE INTO silver_sch.dim_supplier AS tgt
    USING (
        SELECT
            UPPER(supplier_id)      AS supplier_id,
            UPPER(supplier_name)    AS supplier_name,
            UPPER(supplier_country) AS supplier_country,
            lead_time_days,
            performance_score
        FROM silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(supplier_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.supplier_id = src.supplier_id
    WHEN MATCHED THEN UPDATE SET
        tgt.supplier_name     = src.supplier_name,
        tgt.supplier_country  = src.supplier_country,
        tgt.lead_time_days    = src.lead_time_days,
        tgt.performance_score = src.performance_score,
        tgt.is_active         = TRUE,
        tgt.updated_at        = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (supplier_id, supplier_name, supplier_country, lead_time_days, performance_score)
    VALUES
        (src.supplier_id, src.supplier_name, src.supplier_country, src.lead_time_days, src.performance_score);


    -- Part 5: dim_warehouse (SCD1)
    MERGE INTO silver_sch.dim_warehouse AS tgt
    USING (
        SELECT
            UPPER(warehouse_id)       AS warehouse_id,
            UPPER(warehouse_location) AS warehouse_location
        FROM silver_sch.tmp_stream_data
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(warehouse_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.warehouse_id = src.warehouse_id
    WHEN MATCHED THEN UPDATE SET
        tgt.warehouse_location = src.warehouse_location,
        tgt.is_active          = TRUE,
        tgt.updated_at         = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (warehouse_id, warehouse_location)
    VALUES
        (src.warehouse_id, src.warehouse_location);


    -- Part 6: dim_shipment (SCD1)
    MERGE INTO silver_sch.dim_shipment AS tgt
    USING (
        SELECT
            UPPER(shipment_id) AS shipment_id,
            UPPER(carrier)     AS carrier,
            ship_date,
            estimated_delivery
        FROM silver_sch.tmp_stream_data
        WHERE UPPER(shipment_id) <> 'UNKNOWN'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(shipment_id) ORDER BY order_date DESC) = 1
    ) AS src
    ON tgt.shipment_id = src.shipment_id
    WHEN MATCHED THEN UPDATE SET
        tgt.carrier            = src.carrier,
        tgt.ship_date          = src.ship_date,
        tgt.estimated_delivery = src.estimated_delivery,
        tgt.is_active          = TRUE,
        tgt.updated_at         = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT
        (shipment_id, carrier, ship_date, estimated_delivery)
    VALUES
        (src.shipment_id, src.carrier, src.ship_date, src.estimated_delivery);


    -- Part 7: fact_orders
    MERGE INTO silver_sch.fact_orders AS tgt
    USING (
        SELECT
            UPPER(s.order_id)              AS order_id,
            dc.customer_sk,
            dp.product_sk,
            ds.supplier_sk,
            dw.warehouse_sk,
            COALESCE(dsh.shipment_sk, -1)  AS shipment_sk,
            s.order_date,
            UPPER(s.order_status)          AS order_status,
            UPPER(s.payment_status)        AS payment_status,
            s.quantity,
            s.unit_price,
            s.total_amount,
            s.delay_days,
            s.inventory_level,
            s.ingested_at
        FROM silver_sch.tmp_stream_data AS s
        INNER JOIN silver_sch.dim_customer  AS dc  ON dc.customer_id  = UPPER(s.customer_id)
        INNER JOIN silver_sch.dim_product   AS dp  ON dp.product_id   = UPPER(s.product_id)
        INNER JOIN silver_sch.dim_supplier  AS ds  ON ds.supplier_id  = UPPER(s.supplier_id)
        INNER JOIN silver_sch.dim_warehouse AS dw  ON dw.warehouse_id = UPPER(s.warehouse_id)
        LEFT JOIN  silver_sch.dim_shipment  AS dsh ON dsh.shipment_id = UPPER(s.shipment_id)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY UPPER(s.order_id) ORDER BY s.order_date DESC) = 1
    ) AS src
    ON tgt.order_id = src.order_id
    WHEN MATCHED THEN UPDATE SET
        tgt.customer_sk     = src.customer_sk,
        tgt.product_sk      = src.product_sk,
        tgt.supplier_sk     = src.supplier_sk,
        tgt.warehouse_sk    = src.warehouse_sk,
        tgt.shipment_sk     = src.shipment_sk,
        tgt.order_date      = src.order_date,
        tgt.order_status    = src.order_status,
        tgt.payment_status  = src.payment_status,
        tgt.quantity        = src.quantity,
        tgt.unit_price      = src.unit_price,
        tgt.total_amount    = src.total_amount,
        tgt.delay_days      = src.delay_days,
        tgt.inventory_level = src.inventory_level,
        tgt.ingested_at     = src.ingested_at,
        tgt.updated_at      = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
        order_id, customer_sk, product_sk, supplier_sk, warehouse_sk, shipment_sk,
        order_date, order_status, payment_status,
        quantity, unit_price, total_amount, delay_days, inventory_level, ingested_at
    ) VALUES (
        src.order_id, src.customer_sk, src.product_sk, src.supplier_sk, src.warehouse_sk, src.shipment_sk,
        src.order_date, src.order_status, src.payment_status,
        src.quantity, src.unit_price, src.total_amount, src.delay_days, src.inventory_level, src.ingested_at
    );

    COMMIT;

    DROP TABLE IF EXISTS silver_sch.tmp_stream_data;

    RETURN 'sp_silver_to_star completed successfully';

EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;

------------------------------------- Task ------------------------------------
-- Usage : run the procedure every minute, only when the stream has data

CREATE OR REPLACE TASK silver_sch.silver_to_star_task
    WAREHOUSE = flowbridge_pipeline_wh
    SCHEDULE  = '1 MINUTE'
    COMMENT   = 'Calls sp_silver_to_star when the stg_orders stream has data'
    WHEN SYSTEM$STREAM_HAS_DATA('silver_sch.stg_orders_stream')
AS
    CALL silver_sch.sp_silver_to_star();

ALTER TASK silver_sch.silver_to_star_task RESUME;

--------------------------------- Verification --------------------------------
-- Usage : check the stream and fact table

SELECT SYSTEM$STREAM_HAS_DATA('silver_sch.stg_orders_stream');

SELECT * FROM silver_sch.fact_orders LIMIT 100;
