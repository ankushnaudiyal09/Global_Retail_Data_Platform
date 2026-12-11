-- Databricks notebook source
-- DBTITLE 1,sem_sales_order_lines
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_sales_order_lines AS
SELECT
    s.sales_key,
    s.order_id,
    s.order_number,
    s.order_item_id,
    s.order_status,
    -- Date Attributes
    d.date_key AS order_date_key,
    d.full_date AS order_date,
    YEAR(d.full_date) AS order_year,
    QUARTER(d.full_date) AS order_quarter,
    MONTH(d.full_date) AS order_month,
    d.month_name AS order_month_name,
    DATE_FORMAT(d.full_date, 'yyyy-MM') AS order_year_month,
    d.day_name AS order_day_name,
    d.is_weekend,
    -- Customer Attributes
    c.customer_key,
    c.customer_id,
    CONCAT(c.first_name, ' ', c.last_name) AS customer_name,
    c.status AS customer_status,
    -- Product, Category & Brand Attributes
    p.product_key,
    p.sku,
    p.product_name,
    p.variant_name,
    p.category_name,
    p.brand_name,
    -- Geography & Currency Attributes
    g.country_code,
    g.country_name,
    g.region_name,
    cur.currency_code,
    -- Promotion Attributes
    COALESCE(pr.coupon_code, 'NO_COUPON') AS coupon_code,
    COALESCE(pr.discount_type, 'NONE') AS discount_type,
    -- Certified Financial Measures
    s.ordered_quantity,
    s.unit_price,
    s.gross_sales_amount,
    s.discount_amount,
    (s.gross_sales_amount - s.discount_amount) AS net_merchandise_sales,
    s.tax_amount,
    s.net_sales_amount AS gross_line_total_incl_tax,
    (s.ordered_quantity * COALESCE(s.unit_cost_at_sale, 0)) AS cogs_amount,
    ((s.gross_sales_amount - s.discount_amount) - (s.ordered_quantity * COALESCE(s.unit_cost_at_sale, 0))) AS gross_profit_amount
FROM retail_catalog.retail_gold.fact_sales s
LEFT JOIN retail_catalog.retail_gold.dim_date d ON s.order_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_customer c ON s.customer_key = c.customer_key
LEFT JOIN retail_catalog.retail_gold.dim_product p ON s.product_key = p.product_key
LEFT JOIN retail_catalog.retail_gold.dim_geography g ON s.geography_key = g.geography_key
LEFT JOIN retail_catalog.retail_gold.dim_currency cur ON s.currency_key = cur.currency_key
LEFT JOIN retail_catalog.retail_gold.dim_promotion pr ON s.promotion_key = pr.promotion_key;

-- COMMAND ----------

-- DBTITLE 1,sem_fulfillment_lines
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_fulfillment_lines AS
SELECT
    f.shipment_item_id,
    f.shipment_id,
    f.order_id,
    f.order_item_id,
    d.full_date AS shipment_date,
    DATE_FORMAT(d.full_date, 'yyyy-MM') AS shipment_year_month,
    p.sku,
    p.product_name,
    p.category_name,
    p.brand_name,
    w.warehouse_name,
    w.country_code AS warehouse_country,
    car.carrier_name,
    f.shipped_qty,
    COALESCE(f.delivered_qty, 0) AS delivered_qty,
    ROUND(
        (s.gross_sales_amount - s.discount_amount) * 
        (f.shipped_qty / NULLIF(s.ordered_quantity, 0)), 
        2
    ) AS shipped_net_merchandise_amount,
    ROUND(
        (s.gross_sales_amount - s.discount_amount) * 
        (COALESCE(f.delivered_qty, 0) / NULLIF(s.ordered_quantity, 0)), 
        2
    ) AS delivered_net_merchandise_amount
FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment f
LEFT JOIN retail_catalog.retail_gold.fact_sales s ON f.order_item_id = s.order_item_id
LEFT JOIN retail_catalog.retail_gold.dim_date d ON f.shipped_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_product p ON f.product_key = p.product_key
LEFT JOIN retail_catalog.retail_gold.dim_warehouse w ON f.warehouse_key = w.warehouse_key
LEFT JOIN retail_catalog.retail_gold.dim_carrier car ON f.carrier_key = car.carrier_key;

-- COMMAND ----------

-- DBTITLE 1,sem_procurement_po
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_procurement_po AS
SELECT
    po.purchase_key,
    po.purchase_order_id,
    po.po_item_id,
    po.po_status,
    d.full_date AS po_date,
    DATE_FORMAT(d.full_date, 'yyyy-MM') AS po_year_month,
    sup.supplier_name,
    sup.country_code AS supplier_country,
    w.warehouse_name,
    p.sku,
    p.product_name,
    p.category_name,
    cur.currency_code,
    po.ordered_qty,
    po.received_qty,
    po.accepted_qty,
    (po.ordered_qty - po.received_qty) AS open_po_qty,
    po.unit_cost,
    po.purchase_amount AS total_po_spend
FROM retail_catalog.retail_gold.fact_purchase po
LEFT JOIN retail_catalog.retail_gold.dim_date d ON po.po_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_supplier sup ON po.supplier_key = sup.supplier_key
LEFT JOIN retail_catalog.retail_gold.dim_warehouse w ON po.warehouse_key = w.warehouse_key
LEFT JOIN retail_catalog.retail_gold.dim_product p ON po.product_key = p.product_key
LEFT JOIN retail_catalog.retail_gold.dim_currency cur ON po.currency_key = cur.currency_key;

-- COMMAND ----------

-- DBTITLE 1,sem_inventory_snapshot
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_inventory_snapshot AS
SELECT
    i.snapshot_date_key,
    d.full_date AS snapshot_date,
    CASE WHEN i.snapshot_date_key = (SELECT MAX(snapshot_date_key) FROM retail_catalog.retail_gold.fact_inventory_daily)
         THEN TRUE ELSE FALSE END AS is_latest_snapshot,
    w.warehouse_name,
    w.country_code AS warehouse_country,
    p.sku,
    p.product_name,
    p.category_name,
    p.brand_name,
    i.available_quantity,
    i.reserved_quantity,
    i.damaged_quantity,
    i.on_hand_quantity,
    i.stockout_flag
FROM retail_catalog.retail_gold.fact_inventory_daily i
LEFT JOIN retail_catalog.retail_gold.dim_date d ON i.snapshot_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_warehouse w ON i.warehouse_key = w.warehouse_key
LEFT JOIN retail_catalog.retail_gold.dim_product p ON i.product_key = p.product_key;

-- COMMAND ----------

-- DBTITLE 1,sem_payments_ledger
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_payments_ledger AS
SELECT
    pt.transaction_id,
    pt.payment_id,
    pt.order_id,
    d.full_date AS transaction_date,
    DATE_FORMAT(d.full_date, 'yyyy-MM') AS transaction_year_month,
    CONCAT(c.first_name, ' ', c.last_name) AS customer_name,
    pm.payment_method_name,
    cur.currency_code,
    pt.transaction_type,
    pt.transaction_status,
    pt.transaction_amount,
    pt.net_collected_amount
FROM retail_catalog.retail_gold.fact_payment_transaction pt
LEFT JOIN retail_catalog.retail_gold.dim_date d ON pt.transaction_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_customer c ON pt.customer_key = c.customer_key
LEFT JOIN retail_catalog.retail_gold.dim_payment_method pm ON pt.payment_method_key = pm.payment_method_key
LEFT JOIN retail_catalog.retail_gold.dim_currency cur ON pt.currency_key = cur.currency_key;

-- COMMAND ----------

-- DBTITLE 1,sem_returns_refunds
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_returns_refunds AS
SELECT
    r.return_item_id,
    r.return_id,
    r.order_id,
    d.full_date AS return_requested_date,
    DATE_FORMAT(d.full_date, 'yyyy-MM') AS return_year_month,
    CONCAT(c.first_name, ' ', c.last_name) AS customer_name,
    p.sku,
    p.product_name,
    p.category_name,
    p.brand_name,
    r.return_status,
    r.return_reason,
    r.item_condition,
    r.return_qty
FROM retail_catalog.retail_gold.fact_return r
LEFT JOIN retail_catalog.retail_gold.dim_date d ON r.return_requested_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_customer c ON r.customer_key = c.customer_key
LEFT JOIN retail_catalog.retail_gold.dim_product p ON r.product_key = p.product_key;

-- COMMAND ----------

-- DBTITLE 1,sem_shipping_operations
CREATE OR REPLACE VIEW retail_catalog.retail_gold.sem_shipping_operations AS
SELECT
    sh.shipment_id,
    sh.order_id,
    sh.tracking_number,
    sh.shipment_status,
    d.full_date AS shipment_date,
    DATE_FORMAT(d.full_date, 'yyyy-MM') AS shipment_year_month,
    w.warehouse_name,
    w.country_code AS warehouse_country,
    car.carrier_name,
    sh.delivered_on_time_flag,
    sh.shipping_duration_hours
FROM retail_catalog.retail_gold.fact_shipment sh
LEFT JOIN retail_catalog.retail_gold.dim_date d ON sh.shipment_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_warehouse w ON sh.warehouse_key = w.warehouse_key
LEFT JOIN retail_catalog.retail_gold.dim_carrier car ON sh.carrier_key = car.carrier_key;