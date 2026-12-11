-- Databricks notebook source
SELECT 'DIM' AS layer_type, 'dim_date' AS table_name, COUNT(*) AS row_count FROM retail_catalog.retail_gold.dim_date
UNION ALL SELECT 'DIM', 'dim_customer', COUNT(*) FROM retail_catalog.retail_gold.dim_customer
UNION ALL SELECT 'DIM', 'dim_product', COUNT(*) FROM retail_catalog.retail_gold.dim_product
UNION ALL SELECT 'DIM', 'dim_category', COUNT(*) FROM retail_catalog.retail_gold.dim_category
UNION ALL SELECT 'DIM', 'dim_brand', COUNT(*) FROM retail_catalog.retail_gold.dim_brand
UNION ALL SELECT 'DIM', 'dim_supplier', COUNT(*) FROM retail_catalog.retail_gold.dim_supplier
UNION ALL SELECT 'DIM', 'dim_warehouse', COUNT(*) FROM retail_catalog.retail_gold.dim_warehouse
UNION ALL SELECT 'DIM', 'dim_geography', COUNT(*) FROM retail_catalog.retail_gold.dim_geography
UNION ALL SELECT 'DIM', 'dim_currency', COUNT(*) FROM retail_catalog.retail_gold.dim_currency
UNION ALL SELECT 'DIM', 'dim_promotion', COUNT(*) FROM retail_catalog.retail_gold.dim_promotion
UNION ALL SELECT 'DIM', 'dim_payment_method', COUNT(*) FROM retail_catalog.retail_gold.dim_payment_method
UNION ALL SELECT 'DIM', 'dim_carrier', COUNT(*) FROM retail_catalog.retail_gold.dim_carrier
UNION ALL SELECT 'FACT', 'fact_sales', COUNT(*) FROM retail_catalog.retail_gold.fact_sales
UNION ALL SELECT 'FACT', 'fact_purchase', COUNT(*) FROM retail_catalog.retail_gold.fact_purchase
UNION ALL SELECT 'FACT', 'fact_goods_receipt', COUNT(*) FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL SELECT 'FACT', 'fact_inventory_daily', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_daily
UNION ALL SELECT 'FACT', 'fact_inventory_movement', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL SELECT 'FACT', 'fact_payment_transaction', COUNT(*) FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL SELECT 'FACT', 'fact_return', COUNT(*) FROM retail_catalog.retail_gold.fact_return
UNION ALL SELECT 'FACT', 'fact_refund', COUNT(*) FROM retail_catalog.retail_gold.fact_refund
UNION ALL SELECT 'FACT', 'fact_shipment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment
UNION ALL SELECT 'FACT', 'fact_shipment_item_fulfillment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL SELECT 'FACT', 'fact_shipment_tracking_event', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_tracking_event
ORDER BY layer_type, table_name;

-- COMMAND ----------

SELECT 'dim_customer' AS dim_table, COUNT(*) AS duplicate_current_keys
FROM (
    SELECT customer_id FROM retail_catalog.retail_gold.dim_customer
    WHERE is_current = TRUE AND customer_id <> 'UNKNOWN'
    GROUP BY customer_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_product', COUNT(*)
FROM (
    SELECT variant_id FROM retail_catalog.retail_gold.dim_product
    WHERE is_current = TRUE AND variant_id <> 'UNKNOWN'
    GROUP BY variant_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_supplier', COUNT(*)
FROM (
    SELECT supplier_id FROM retail_catalog.retail_gold.dim_supplier
    WHERE is_current = TRUE AND supplier_id <> 'UNKNOWN'
    GROUP BY supplier_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_warehouse', COUNT(*)
FROM (
    SELECT warehouse_id FROM retail_catalog.retail_gold.dim_warehouse
    WHERE is_current = TRUE AND warehouse_id <> 'UNKNOWN'
    GROUP BY warehouse_id HAVING COUNT(*) > 1
);

-- COMMAND ----------

SELECT
    'fact_sales' AS fact_table,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT order_item_id) AS distinct_grain_keys,
    SUM(CASE WHEN customer_key = -1 OR product_key = -1 THEN 1 ELSE 0 END) AS unknown_fk_rows
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT
    'fact_shipment_item_fulfillment',
    COUNT(*),
    COUNT(DISTINCT shipment_item_id),
    SUM(CASE WHEN product_key = -1 OR warehouse_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL
SELECT
    'fact_payment_transaction',
    COUNT(*),
    COUNT(DISTINCT transaction_id),
    SUM(CASE WHEN customer_key = -1 OR payment_method_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_payment_transaction;

-- COMMAND ----------

SELECT 'DIM' AS layer, 'dim_date' AS table_name, COUNT(*) AS total_rows, SUM(CASE WHEN date_key = -1 THEN 1 ELSE 0 END) AS unknown_member_rows FROM retail_catalog.retail_gold.dim_date
UNION ALL SELECT 'DIM', 'dim_customer', COUNT(*), SUM(CASE WHEN customer_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_customer
UNION ALL SELECT 'DIM', 'dim_product', COUNT(*), SUM(CASE WHEN product_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_product
UNION ALL SELECT 'DIM', 'dim_category', COUNT(*), SUM(CASE WHEN category_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_category
UNION ALL SELECT 'DIM', 'dim_brand', COUNT(*), SUM(CASE WHEN brand_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_brand
UNION ALL SELECT 'DIM', 'dim_supplier', COUNT(*), SUM(CASE WHEN supplier_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_supplier
UNION ALL SELECT 'DIM', 'dim_warehouse', COUNT(*), SUM(CASE WHEN warehouse_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_warehouse
UNION ALL SELECT 'DIM', 'dim_geography', COUNT(*), SUM(CASE WHEN geography_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_geography
UNION ALL SELECT 'DIM', 'dim_currency', COUNT(*), SUM(CASE WHEN currency_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_currency
UNION ALL SELECT 'DIM', 'dim_promotion', COUNT(*), SUM(CASE WHEN promotion_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_promotion
UNION ALL SELECT 'DIM', 'dim_payment_method', COUNT(*), SUM(CASE WHEN payment_method_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_payment_method
UNION ALL SELECT 'DIM', 'dim_carrier', COUNT(*), SUM(CASE WHEN carrier_key = -1 THEN 1 ELSE 0 END) FROM retail_catalog.retail_gold.dim_carrier
UNION ALL SELECT 'FACT', 'fact_sales', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_sales
UNION ALL SELECT 'FACT', 'fact_purchase', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_purchase
UNION ALL SELECT 'FACT', 'fact_goods_receipt', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL SELECT 'FACT', 'fact_inventory_daily', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_inventory_daily
UNION ALL SELECT 'FACT', 'fact_inventory_movement', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL SELECT 'FACT', 'fact_payment_transaction', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL SELECT 'FACT', 'fact_return', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_return
UNION ALL SELECT 'FACT', 'fact_refund', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_refund
UNION ALL SELECT 'FACT', 'fact_shipment', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_shipment
UNION ALL SELECT 'FACT', 'fact_shipment_item_fulfillment', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL SELECT 'FACT', 'fact_shipment_tracking_event', COUNT(*), 0 FROM retail_catalog.retail_gold.fact_shipment_tracking_event
ORDER BY layer, table_name;

-- COMMAND ----------

SELECT 'dim_customer_dup_current' AS check_name, COUNT(*) AS violation_count
FROM (
    SELECT customer_id FROM retail_catalog.retail_gold.dim_customer
    WHERE is_current = TRUE AND customer_key <> -1
    GROUP BY customer_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_product_dup_current', COUNT(*)
FROM (
    SELECT variant_id FROM retail_catalog.retail_gold.dim_product
    WHERE is_current = TRUE AND product_key <> -1
    GROUP BY variant_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_supplier_dup_current', COUNT(*)
FROM (
    SELECT supplier_id FROM retail_catalog.retail_gold.dim_supplier
    WHERE is_current = TRUE AND supplier_key <> -1
    GROUP BY supplier_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_warehouse_dup_current', COUNT(*)
FROM (
    SELECT warehouse_id FROM retail_catalog.retail_gold.dim_warehouse
    WHERE is_current = TRUE AND warehouse_key <> -1
    GROUP BY warehouse_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_customer_invalid_interval', COUNT(*)
FROM retail_catalog.retail_gold.dim_customer
WHERE effective_to IS NOT NULL AND effective_from >= effective_to
UNION ALL
SELECT 'dim_product_invalid_interval', COUNT(*)
FROM retail_catalog.retail_gold.dim_product
WHERE effective_to IS NOT NULL AND effective_from >= effective_to;

-- COMMAND ----------

SELECT 'fact_sales' AS fact_table, COUNT(*) AS total_rows, COUNT(DISTINCT order_item_id) AS distinct_grain_keys,
       SUM(CASE WHEN order_date_key = -1 OR customer_key = -1 OR product_key = -1 OR currency_key = -1 THEN 1 ELSE 0 END) AS unknown_fk_rows
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT 'fact_purchase', COUNT(*), COUNT(DISTINCT po_item_id),
       SUM(CASE WHEN po_date_key = -1 OR supplier_key = -1 OR product_key = -1 OR warehouse_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_purchase
UNION ALL
SELECT 'fact_goods_receipt', COUNT(*), COUNT(DISTINCT receipt_item_id),
       SUM(CASE WHEN receipt_date_key = -1 OR supplier_key = -1 OR product_key = -1 OR warehouse_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL
SELECT 'fact_inventory_daily', COUNT(*), COUNT(DISTINCT CONCAT(snapshot_date_key, '_', product_key, '_', warehouse_key)),
       SUM(CASE WHEN snapshot_date_key = -1 OR product_key = -1 OR warehouse_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_inventory_daily
UNION ALL
SELECT 'fact_inventory_movement', COUNT(*), COUNT(DISTINCT movement_id),
       SUM(CASE WHEN movement_date_key = -1 OR product_key = -1 OR warehouse_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL
SELECT 'fact_payment_transaction', COUNT(*), COUNT(DISTINCT transaction_id),
       SUM(CASE WHEN transaction_date_key = -1 OR customer_key = -1 OR payment_method_key = -1 OR currency_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT 'fact_return', COUNT(*), COUNT(DISTINCT return_item_id),
       SUM(CASE WHEN return_requested_date_key = -1 OR customer_key = -1 OR product_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_return
UNION ALL
SELECT 'fact_refund', COUNT(*), COUNT(DISTINCT refund_id),
       SUM(CASE WHEN refund_date_key = -1 OR customer_key = -1 OR currency_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_refund
UNION ALL
SELECT 'fact_shipment', COUNT(*), COUNT(DISTINCT shipment_id),
       SUM(CASE WHEN warehouse_key = -1 OR carrier_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_shipment
UNION ALL
SELECT 'fact_shipment_item_fulfillment', COUNT(*), COUNT(DISTINCT shipment_item_id),
       SUM(CASE WHEN product_key = -1 OR warehouse_key = -1 OR carrier_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL
SELECT 'fact_shipment_tracking_event', COUNT(*), COUNT(DISTINCT tracking_event_id),
       SUM(CASE WHEN event_date_key = -1 OR carrier_key = -1 THEN 1 ELSE 0 END)
FROM retail_catalog.retail_gold.fact_shipment_tracking_event
ORDER BY fact_table;

-- COMMAND ----------

SELECT 'sales_net_mismatch' AS rule_check, COUNT(*) AS failed_rows
FROM retail_catalog.retail_gold.fact_sales
WHERE ROUND((gross_sales_amount - discount_amount) - net_sales_amount, 2) <> 0
UNION ALL
SELECT 'inventory_bucket_mismatch', COUNT(*)
FROM retail_catalog.retail_gold.fact_inventory_daily
WHERE ROUND((available_quantity + reserved_quantity + damaged_quantity) - on_hand_quantity, 3) <> 0
UNION ALL
SELECT 'receipt_qty_mismatch', COUNT(*)
FROM retail_catalog.retail_gold.fact_goods_receipt
WHERE ROUND((accepted_qty + damaged_qty) - received_qty, 3) <> 0
UNION ALL
SELECT 'po_over_receipt_check', COUNT(*)
FROM retail_catalog.retail_gold.fact_purchase
WHERE received_qty > ordered_qty;

-- COMMAND ----------

SELECT COUNT(*) AS failed_rows
FROM retail_catalog.retail_gold.fact_sales
WHERE ROUND((gross_sales_amount - discount_amount + tax_amount) - net_sales_amount, 2) <> 0;