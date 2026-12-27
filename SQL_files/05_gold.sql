/* ============================================================================
   FILE  : 05_gold.sql
   USAGE : Gold layer (DEV) - auto-refreshing dynamic tables with KPIs.
   RUN AS: SYSADMIN
   NEEDS : 04_silver_stage2.sql
   FLOW  : fact + dimensions -> agg_base -> 4 KPI tables
   ============================================================================ */

USE ROLE SYSADMIN;
USE DATABASE flowbridge_dev_db;
USE SCHEMA gold_sch;
USE WAREHOUSE flowbridge_pipeline_wh;


---------------------------------- Base Table ---------------------------------
-- Usage : joins the fact with all dimensions (refreshes within 1 minute)

CREATE OR REPLACE DYNAMIC TABLE gold_sch.agg_base
    TARGET_LAG = '1 MINUTE'
    WAREHOUSE  = flowbridge_pipeline_wh
    COMMENT    = 'Base dynamic table'
AS
SELECT
    f.order_id,
    f.order_date,
    f.order_status,
    f.payment_status,

    f.quantity,
    f.unit_price,
    f.total_amount,
    f.delay_days,
    f.inventory_level,

    f.ingested_at,

    c.customer_id,
    c.customer_name,
    c.customer_region,
    c.customer_segment,

    p.product_id,
    p.product_name,
    p.category,

    sp.supplier_id,
    sp.supplier_name,
    sp.supplier_country,
    sp.lead_time_days,
    sp.performance_score,

    w.warehouse_id,
    w.warehouse_location,

    sh.shipment_id,
    sh.carrier,
    sh.ship_date,
    sh.estimated_delivery
FROM silver_sch.fact_orders        AS f
JOIN silver_sch.dim_customer       AS c  ON f.customer_sk  = c.customer_sk
JOIN silver_sch.dim_product        AS p  ON f.product_sk   = p.product_sk
JOIN silver_sch.dim_supplier       AS sp ON f.supplier_sk  = sp.supplier_sk
JOIN silver_sch.dim_warehouse      AS w  ON f.warehouse_sk = w.warehouse_sk
LEFT JOIN silver_sch.dim_shipment  AS sh ON f.shipment_sk  = sh.shipment_sk;


------------------------------- Order Fulfillment -----------------------------
-- Usage : order, revenue and payment KPIs by region and segment

CREATE OR REPLACE DYNAMIC TABLE gold_sch.agg_order_fulfillment
    TARGET_LAG = '1 MINUTE'
    WAREHOUSE  = flowbridge_pipeline_wh
    COMMENT    = 'Order fulfillment KPIs by customer region.'
AS
SELECT
    customer_region,
    customer_segment,

    -- Order counts
    COUNT(order_id) AS total_orders,
    COUNT(CASE WHEN order_status = 'DELIVERED' THEN 1 END)               AS delivered_orders,
    COUNT(CASE WHEN order_status IN ('PENDING', 'PROCESSING') THEN 1 END) AS pending_orders,
    COUNT(CASE WHEN order_status = 'CANCELLED' THEN 1 END)               AS cancelled_orders,
    COUNT(CASE WHEN order_status = 'IN TRANSIT' THEN 1 END)              AS in_transit_orders,

    -- Fulfillment rate: delivered / total * 100
    ROUND(
        COUNT(CASE WHEN order_status = 'DELIVERED' THEN 1 END)
        / NULLIF(COUNT(order_id), 0) * 100.0,
    2) AS fulfillment_rate_pct,

    -- Revenue KPIs
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS avg_order_value,

    -- Payment breakdown
    COUNT(CASE WHEN payment_status = 'PAID' THEN 1 END)    AS paid_orders,
    COUNT(CASE WHEN payment_status = 'PENDING' THEN 1 END) AS payment_pending_orders,
    COUNT(CASE WHEN payment_status = 'OVERDUE' THEN 1 END) AS overdue_orders
FROM gold_sch.agg_base
GROUP BY
    customer_region,
    customer_segment;


----------------------------- Supplier Performance ----------------------------
-- Usage : delivery and revenue KPIs per supplier

CREATE OR REPLACE DYNAMIC TABLE gold_sch.agg_supplier_performance
    TARGET_LAG = '1 MINUTE'
    WAREHOUSE  = flowbridge_pipeline_wh
    COMMENT    = 'Supplier performance KPIs.'
AS
SELECT
    supplier_id,
    supplier_name,
    supplier_country,

    -- Order volume
    COUNT(order_id) AS total_orders,

    -- Performance metrics
    ROUND(AVG(performance_score), 2) AS avg_performance_score,
    ROUND(AVG(lead_time_days), 2)    AS avg_lead_time_days,

    -- Revenue
    ROUND(SUM(total_amount), 2) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS avg_order_value,

    -- Delay metrics
    COUNT(CASE WHEN delay_days = 0 THEN 1 END) AS on_time_orders,
    COUNT(CASE WHEN delay_days > 0 THEN 1 END) AS delayed_orders,

    -- On-time rate
    ROUND(
        COUNT(CASE WHEN delay_days = 0 THEN 1 END)
        / NULLIF(COUNT(order_id), 0) * 100.0,
    2) AS on_time_rate_pct,

    -- Average delay when delayed
    ROUND(AVG(CASE WHEN delay_days > 0 THEN delay_days END), 2) AS avg_delay_days
FROM gold_sch.agg_base
GROUP BY
    supplier_id,
    supplier_name,
    supplier_country;


------------------------------ Inventory Turnover -----------------------------
-- Usage : stock movement by warehouse and category

CREATE OR REPLACE DYNAMIC TABLE gold_sch.agg_inventory_turnover
    TARGET_LAG = '1 MINUTE'
    WAREHOUSE  = flowbridge_pipeline_wh
    COMMENT    = 'Inventory turnover KPIs by warehouse and category.'
AS
SELECT
    warehouse_id,
    warehouse_location,
    category,

    -- Order volume
    COUNT(order_id) AS total_orders,
    SUM(quantity)   AS total_quantity_ordered,

    -- Inventory metrics
    ROUND(AVG(inventory_level), 2) AS avg_inventory_level,
    MIN(inventory_level)           AS min_inventory_level,
    MAX(inventory_level)           AS max_inventory_level,

    -- Revenue
    ROUND(SUM(total_amount), 2) AS total_revenue,

    -- Inventory turnover ratio (higher = faster-moving inventory)
    ROUND(SUM(quantity) / NULLIF(AVG(inventory_level), 0), 2) AS inventory_turnover_ratio
FROM gold_sch.agg_base
GROUP BY
    warehouse_id,
    warehouse_location,
    category;


------------------------------- Shipment Delays -------------------------------
-- Usage : on-time performance by carrier and region

CREATE OR REPLACE DYNAMIC TABLE gold_sch.agg_shipment_delays
    TARGET_LAG = '1 MINUTE'
    WAREHOUSE  = flowbridge_pipeline_wh
    COMMENT    = 'Shipment delay KPIs by carrier. Only shipped orders included.'
AS
SELECT
    carrier,
    customer_region,

    -- Shipment counts
    COUNT(order_id)                            AS total_shipments,
    COUNT(CASE WHEN delay_days = 0 THEN 1 END) AS on_time_shipments,
    COUNT(CASE WHEN delay_days > 0 THEN 1 END) AS delayed_shipments,

    -- On-time rate
    ROUND(
        COUNT(CASE WHEN delay_days = 0 THEN 1 END)
        / NULLIF(COUNT(order_id), 0) * 100.0,
    2) AS on_time_rate_pct,

    -- Delay metrics
    ROUND(AVG(delay_days), 2) AS avg_delay_days,
    MAX(delay_days)           AS max_delay_days,

    -- Revenue
    ROUND(SUM(total_amount), 2) AS total_revenue
FROM gold_sch.agg_base
WHERE shipment_id IS NOT NULL   -- rows that have a shipment record
GROUP BY
    carrier,
    customer_region;


-------------------------------- Verification ---------------------------------
-- Usage : check KPI output and refresh history

SELECT * FROM gold_sch.agg_order_fulfillment;
SELECT * FROM gold_sch.agg_supplier_performance;
SELECT * FROM gold_sch.agg_inventory_turnover;
SELECT * FROM gold_sch.agg_shipment_delays;

SELECT *
FROM TABLE(information_schema.dynamic_table_refresh_history())
WHERE schema_name = 'GOLD_SCH'
ORDER BY refresh_start_time DESC
LIMIT 10;
