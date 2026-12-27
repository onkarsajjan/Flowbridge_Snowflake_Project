/* ============================================================================
   FILE  : 06_serving.sql
   USAGE : Serving layer (DEV) - secure views over the gold tables.
   RUN AS: SYSADMIN
   NEEDS : 05_gold.sql
   ============================================================================ */

USE ROLE SYSADMIN;
USE DATABASE flowbridge_dev_db;
USE SCHEMA serving_sch;
USE WAREHOUSE flowbridge_analytics_wh;


---------------------------- Order Fulfillment View ---------------------------
-- Usage : fulfillment KPIs for consumers

CREATE OR REPLACE SECURE VIEW serving_sch.vw_order_fulfillment
    COMMENT = 'Secure view for gold_sch.agg_order_fulfillment'
AS
SELECT
    customer_region,
    customer_segment,
    total_orders,
    delivered_orders,
    pending_orders,
    cancelled_orders,
    in_transit_orders,
    fulfillment_rate_pct,
    total_revenue,
    avg_order_value,
    paid_orders,
    payment_pending_orders,
    overdue_orders
FROM gold_sch.agg_order_fulfillment;

-------------------------- Supplier Performance View --------------------------
-- Usage : supplier scorecard for consumers

CREATE OR REPLACE SECURE VIEW serving_sch.vw_supplier_performance
    COMMENT = 'Secure view for gold_sch.agg_supplier_performance'
AS
SELECT
    supplier_id,
    supplier_name,
    supplier_country,
    total_orders,
    avg_performance_score,
    avg_lead_time_days,
    total_revenue,
    avg_order_value,
    on_time_orders,
    delayed_orders,
    on_time_rate_pct,
    avg_delay_days
FROM gold_sch.agg_supplier_performance;

--------------------------- Inventory Turnover View ---------------------------
-- Usage : inventory KPIs for consumers

CREATE OR REPLACE SECURE VIEW serving_sch.vw_inventory_turnover
    COMMENT = 'Secure view for gold_sch.agg_inventory_turnover'
AS
SELECT
    warehouse_id,
    warehouse_location,
    category,
    total_orders,
    total_quantity_ordered,
    avg_inventory_level,
    min_inventory_level,
    max_inventory_level,
    total_revenue,
    inventory_turnover_ratio
FROM gold_sch.agg_inventory_turnover;

----------------------------- Shipment Delays View ----------------------------
-- Usage : carrier delay KPIs for consumers

CREATE OR REPLACE SECURE VIEW serving_sch.vw_shipment_delays
    COMMENT = 'Secure view for gold_sch.agg_shipment_delays'
AS
SELECT
    carrier,
    customer_region,
    total_shipments,
    on_time_shipments,
    delayed_shipments,
    on_time_rate_pct,
    avg_delay_days,
    max_delay_days,
    total_revenue
FROM gold_sch.agg_shipment_delays;
