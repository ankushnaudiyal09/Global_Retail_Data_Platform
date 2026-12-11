-- Databricks notebook source
-- =========================================================================
-- 1. CONTROL & ORCHESTRATION AUDIT (Watermarks, File Ledger, Run Logs)
-- =========================================================================
SELECT 
    '1_CONTROL_SUMMARY' AS check_group,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.meta_table_config WHERE is_active = TRUE) AS active_db_tables,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.meta_watermark WHERE last_success_timestamp IS NOT NULL) AS watermarks_advanced,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.processed_file_ledger WHERE processing_status = 'SUCCESS') AS files_processed,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.meta_pipeline_run_log WHERE run_status = 'FAILED') AS failed_runs;

-- Check latest batch run logs
SELECT pipeline_id, batch_id, run_status, SUM(records_read) AS total_read, SUM(records_written) AS total_written, SUM(records_rejected) AS total_rejected
FROM retail_catalog.retail_control.meta_pipeline_run_log
GROUP BY pipeline_id, batch_id, run_status
ORDER BY MAX(created_at) DESC
LIMIT 10;

-- =========================================================================
-- 2. BRONZE -> SILVER RECONCILIATION & DQ GATE CHECK
-- =========================================================================
SELECT 
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_rejected_records) AS total_rejected_rows,
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_data_quality_issues) AS total_dq_warnings,
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_reconciliation_results WHERE disposition != 'MATCHED') AS unmatched_feed_rows;

-- Row-count parity check on core transactional entities (Bronze vs Silver)
SELECT 'orders' AS entity,
       (SELECT COUNT(DISTINCT order_id) FROM retail_catalog.retail_bronze.bronze_neon_orders) AS bronze_unique,
       (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_orders) AS silver_count
UNION ALL
SELECT 'order_items',
       (SELECT COUNT(DISTINCT order_item_id) FROM retail_catalog.retail_bronze.bronze_neon_order_items),
       (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_order_items)
UNION ALL
SELECT 'payment_transactions',
       (SELECT COUNT(DISTINCT transaction_id) FROM retail_catalog.retail_bronze.bronze_neon_payment_transactions),
       (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_payment_transactions)
UNION ALL
SELECT 'shipments',
       (SELECT COUNT(DISTINCT shipment_id) FROM retail_catalog.retail_bronze.bronze_neon_shipments),
       (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_shipments);

-- =========================================================================
-- 3. GOLD SCD TYPE 2 INTEGRITY & FACT GRAIN UNIQUENESS CHECK
-- =========================================================================
SELECT 'dim_customer_scd2_violations' AS check_name, COUNT(*) AS violation_count
FROM (SELECT customer_id FROM retail_catalog.retail_gold.dim_customer WHERE is_current = TRUE GROUP BY customer_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'dim_product_scd2_violations', COUNT(*)
FROM (SELECT variant_id FROM retail_catalog.retail_gold.dim_product WHERE is_current = TRUE GROUP BY variant_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'fact_sales_grain_duplicates', COUNT(*)
FROM (SELECT order_item_id FROM retail_catalog.retail_gold.fact_sales GROUP BY order_item_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'fact_fulfillment_grain_duplicates', COUNT(*)
FROM (SELECT shipment_item_id FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment GROUP BY shipment_item_id HAVING COUNT(*) > 1);

-- =========================================================================
-- 4. SILVER -> GOLD -> DASHBOARD KPI RECONCILIATION (Single Source of Truth)
-- =========================================================================
SELECT 
    'SILVER_ORDERS' AS source_layer,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(oi.quantity) AS total_units,
    ROUND(SUM(oi.line_total - oi.tax_amount), 2) AS booked_net_sales
FROM retail_catalog.retail_silver.silver_orders o
JOIN retail_catalog.retail_silver.silver_order_items oi ON o.order_id = oi.order_id
UNION ALL
SELECT 
    'GOLD_SEMANTIC_VIEW',
    COUNT(DISTINCT order_id),
    SUM(ordered_quantity),
    ROUND(SUM(net_merchandise_sales), 2)
FROM retail_catalog.retail_gold.sem_sales_order_lines;

-- COMMAND ----------

SELECT 
    (SELECT COUNT(*) FROM retail_catalog.retail_control.meta_table_config WHERE is_active = TRUE) AS active_db_tables,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.meta_watermark WHERE last_success_timestamp IS NOT NULL) AS watermarks_advanced,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.processed_file_ledger WHERE processing_status = 'SUCCESS') AS files_processed,
    (SELECT COUNT(*) FROM retail_catalog.retail_control.meta_pipeline_run_log WHERE run_status = 'FAILED') AS failed_runs;

-- COMMAND ----------

SELECT 
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_rejected_records) AS total_rejected_rows,
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_data_quality_issues) AS total_dq_warnings,
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_reconciliation_results WHERE disposition != 'MATCHED') AS unmatched_feed_rows;

-- COMMAND ----------

SELECT 'dim_customer_scd2_violations' AS check_name, COUNT(*) AS violation_count
FROM (SELECT customer_id FROM retail_catalog.retail_gold.dim_customer WHERE is_current = TRUE GROUP BY customer_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'dim_product_scd2_violations', COUNT(*)
FROM (SELECT variant_id FROM retail_catalog.retail_gold.dim_product WHERE is_current = TRUE GROUP BY variant_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'fact_sales_grain_duplicates', COUNT(*)
FROM (SELECT order_item_id FROM retail_catalog.retail_gold.fact_sales GROUP BY order_item_id HAVING COUNT(*) > 1)
UNION ALL
SELECT 'fact_fulfillment_grain_duplicates', COUNT(*)
FROM (SELECT shipment_item_id FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment GROUP BY shipment_item_id HAVING COUNT(*) > 1);

-- COMMAND ----------

-- 1. Check SCD Type 2 history for Aarav Sharma (Must show 2 rows: key 1 expired, key 21 current)
SELECT customer_key, customer_id, full_name, effective_from, effective_to, is_current
FROM retail_catalog.retail_gold.dim_customer
WHERE customer_id = '70000000-0000-4000-8000-000000000001'
ORDER BY customer_key;

-- 2. Verify Point-in-Time Surrogate Key resolution in fact_sales
SELECT order_id, order_item_id, customer_key, net_sales_amount
FROM retail_catalog.retail_gold.fact_sales
WHERE customer_key IN (1, 21)
ORDER BY customer_key, order_id;

-- COMMAND ----------

-- 1. Verify Payment Separation: Attempted volume increases, Net Collected ignores FAILED (50,000)
SELECT 
    COUNT(*) AS total_attempts,
    SUM(transaction_amount) AS total_attempted_amount,
    SUM(net_collected_amount) AS net_collected_amount,
    SUM(CASE WHEN transaction_status = 'FAILED' THEN transaction_amount ELSE 0 END) AS failed_amount
FROM retail_catalog.retail_gold.fact_payment_transaction;

-- 2. Verify Cancelled Order Isolation in Semantic View
SELECT 
    order_status,
    COUNT(DISTINCT order_id) AS order_count,
    ROUND(SUM(net_merchandise_sales), 2) AS net_sales
FROM retail_catalog.retail_gold.sem_sales_order_lines
GROUP BY order_status
ORDER BY order_status;

-- COMMAND ----------

-- 1. Enable Liquid Clustering metadata BEFORE mass data load
ALTER TABLE retail_catalog.retail_gold.fact_sales 
CLUSTER BY (order_date_key, customer_key, product_key);

ALTER TABLE retail_catalog.retail_gold.fact_payment_transaction 
CLUSTER BY (transaction_date_key, transaction_status);

ALTER TABLE retail_catalog.retail_gold.fact_inventory_daily 
CLUSTER BY (snapshot_date_key, warehouse_key, product_key);

-- 2. Verify clusteringColumns is registered
DESCRIBE DETAIL retail_catalog.retail_gold.fact_sales;

-- COMMAND ----------

-- =====================================================================
-- 1. ENABLE SILVER LIQUID CLUSTERING, CHANGE DATA FEED (CDF) & OPTIMIZE
-- =====================================================================
ALTER TABLE retail_catalog.retail_silver.silver_orders 
CLUSTER BY (order_date, customer_id, order_status);

ALTER TABLE retail_catalog.retail_silver.silver_order_items 
CLUSTER BY (order_id, variant_id);

ALTER TABLE retail_catalog.retail_gold.dim_customer 
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

ALTER TABLE retail_catalog.retail_gold.fact_sales 
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

OPTIMIZE retail_catalog.retail_gold.fact_sales;
OPTIMIZE retail_catalog.retail_gold.fact_payment_transaction;
OPTIMIZE retail_catalog.retail_gold.fact_shipment;
OPTIMIZE retail_catalog.retail_gold.fact_inventory_movement;
OPTIMIZE retail_catalog.retail_gold.dim_customer;
OPTIMIZE retail_catalog.retail_silver.silver_orders;
OPTIMIZE retail_catalog.retail_silver.silver_order_items;

VACUUM retail_catalog.retail_gold.fact_sales RETAIN 168 HOURS;
VACUUM retail_catalog.retail_gold.fact_payment_transaction RETAIN 168 HOURS;

-- =====================================================================
-- 2. VERIFY ALL 11 GOLD FACTS & SEMANTIC VIEW TOTALS
-- =====================================================================
SELECT 'fact_sales' AS table_name, COUNT(*) AS row_count FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT 'fact_payment_transaction', COUNT(*) FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT 'fact_shipment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment
UNION ALL
SELECT 'fact_shipment_item_fulfillment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL
SELECT 'fact_shipment_tracking_event', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_tracking_event
UNION ALL
SELECT 'fact_return', COUNT(*) FROM retail_catalog.retail_gold.fact_return
UNION ALL
SELECT 'fact_refund', COUNT(*) FROM retail_catalog.retail_gold.fact_refund
UNION ALL
SELECT 'fact_purchase', COUNT(*) FROM retail_catalog.retail_gold.fact_purchase
UNION ALL
SELECT 'fact_goods_receipt', COUNT(*) FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL
SELECT 'fact_inventory_movement', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL
SELECT 'fact_inventory_daily', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_daily;

-- COMMAND ----------

SELECT 
    t.table_config_id,
    t.source_table,
    t.bronze_table,
    t.load_type,
    t.watermark_column,
    w.last_success_timestamp,
    w.last_success_key
FROM retail_catalog.retail_control.meta_table_config t
JOIN retail_catalog.retail_control.meta_watermark w
    ON t.table_config_id = w.table_config_id
WHERE t.source_table IN (
    'payments', 'payment_transactions',
    'returns', 'return_items', 'refunds',
    'shipment_tracking', 'product_reviews'
)
ORDER BY t.source_table;

-- COMMAND ----------

UPDATE retail_catalog.retail_control.meta_watermark
SET 
    last_success_timestamp = TIMESTAMP '2026-01-01 00:00:00',
    last_success_key = NULL,
    updated_at = CURRENT_TIMESTAMP()
WHERE table_config_id IN (
    'TBL_PAYMENT_TRANSACTIONS',
    'TBL_SHIPMENT_TRACKING',
    'TBL_RETURNS',
    'TBL_RETURN_ITEMS',
    'TBL_REFUNDS'
);

-- COMMAND ----------

-- =====================================================================
-- 1. VERIFY ALL 11 GOLD FACTS ARE FULLY POPULATED
-- =====================================================================
SELECT 'fact_sales' AS table_name, COUNT(*) AS row_count FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT 'fact_payment_transaction', COUNT(*) FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT 'fact_shipment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment
UNION ALL
SELECT 'fact_shipment_item_fulfillment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL
SELECT 'fact_shipment_tracking_event', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_tracking_event
UNION ALL
SELECT 'fact_return', COUNT(*) FROM retail_catalog.retail_gold.fact_return
UNION ALL
SELECT 'fact_refund', COUNT(*) FROM retail_catalog.retail_gold.fact_refund
UNION ALL
SELECT 'fact_purchase', COUNT(*) FROM retail_catalog.retail_gold.fact_purchase
UNION ALL
SELECT 'fact_goods_receipt', COUNT(*) FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL
SELECT 'fact_inventory_movement', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL
SELECT 'fact_inventory_daily', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_daily
ORDER BY table_name;

-- =====================================================================
-- 2. COMPACT NEWLY SYNCED GOLD TABLES & CHECK COMMIT HISTORY
-- =====================================================================
OPTIMIZE retail_catalog.retail_gold.fact_payment_transaction;
OPTIMIZE retail_catalog.retail_gold.fact_shipment_tracking_event;
OPTIMIZE retail_catalog.retail_gold.fact_return;
OPTIMIZE retail_catalog.retail_gold.fact_refund;

DESCRIBE HISTORY retail_catalog.retail_gold.fact_sales LIMIT 5;

-- =====================================================================
-- 3. UNITY CATALOG DYNAMIC PII MASKING & GOVERNANCE TAGS ON DIM_CUSTOMER
-- =====================================================================
CREATE OR REPLACE FUNCTION retail_catalog.retail_gold.mask_pii_string(val STRING)
RETURNS STRING
RETURN CASE
    WHEN is_account_group_member('account users') AND NOT is_account_group_member('admins')
        THEN CONCAT(LEFT(val, 2), '****', RIGHT(val, 4))
    ELSE val
END;

ALTER TABLE retail_catalog.retail_gold.dim_customer
ALTER COLUMN email SET MASK retail_catalog.retail_gold.mask_pii_string;

ALTER TABLE retail_catalog.retail_gold.dim_customer
ALTER COLUMN phone SET MASK retail_catalog.retail_gold.mask_pii_string;

ALTER TABLE retail_catalog.retail_gold.dim_customer
SET TAGS ('pii' = 'true', 'compliance' = 'gdpr_dpdp', 'domain' = 'customer_360');

ALTER TABLE retail_catalog.retail_gold.fact_sales
SET TAGS ('tier' = 'gold_certified', 'domain' = 'revenue_analytics');

-- COMMAND ----------

SELECT 'fact_sales' AS table_name, COUNT(*) AS row_count FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT 'fact_payment_transaction', COUNT(*) FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT 'fact_shipment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment
UNION ALL
SELECT 'fact_shipment_item_fulfillment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL
SELECT 'fact_shipment_tracking_event', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_tracking_event
UNION ALL
SELECT 'fact_return', COUNT(*) FROM retail_catalog.retail_gold.fact_return
UNION ALL
SELECT 'fact_refund', COUNT(*) FROM retail_catalog.retail_gold.fact_refund
UNION ALL
SELECT 'fact_purchase', COUNT(*) FROM retail_catalog.retail_gold.fact_purchase
UNION ALL
SELECT 'fact_goods_receipt', COUNT(*) FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL
SELECT 'fact_inventory_movement', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL
SELECT 'fact_inventory_daily', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_daily
ORDER BY table_name;

-- COMMAND ----------

-- =====================================================================
-- FINAL VERIFICATION: ALL 11 GOLD FACTS & OPTIMIZATION
-- =====================================================================
OPTIMIZE retail_catalog.retail_gold.fact_return;
OPTIMIZE retail_catalog.retail_gold.fact_refund;

SELECT 'fact_sales' AS table_name, COUNT(*) AS row_count FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT 'fact_payment_transaction', COUNT(*) FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT 'fact_shipment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment
UNION ALL
SELECT 'fact_shipment_item_fulfillment', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_item_fulfillment
UNION ALL
SELECT 'fact_shipment_tracking_event', COUNT(*) FROM retail_catalog.retail_gold.fact_shipment_tracking_event
UNION ALL
SELECT 'fact_return', COUNT(*) FROM retail_catalog.retail_gold.fact_return
UNION ALL
SELECT 'fact_refund', COUNT(*) FROM retail_catalog.retail_gold.fact_refund
UNION ALL
SELECT 'fact_purchase', COUNT(*) FROM retail_catalog.retail_gold.fact_purchase
UNION ALL
SELECT 'fact_goods_receipt', COUNT(*) FROM retail_catalog.retail_gold.fact_goods_receipt
UNION ALL
SELECT 'fact_inventory_movement', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_movement
UNION ALL
SELECT 'fact_inventory_daily', COUNT(*) FROM retail_catalog.retail_gold.fact_inventory_daily
ORDER BY table_name;

-- COMMAND ----------

-- =====================================================================
-- BLOCK B: MASTER PRODUCTION CERTIFICATION AUDIT
-- =====================================================================

-- 1. SCD TYPE 2 INTEGRITY CHECK (0 Multiple-Current Violations Expected)
SELECT 'dim_customer_scd2_dup' AS check_name, COUNT(*) AS violations
FROM (
    SELECT customer_id FROM retail_catalog.retail_gold.dim_customer
    WHERE is_current = TRUE AND customer_key <> -1
    GROUP BY customer_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_product_scd2_dup', COUNT(*)
FROM (
    SELECT variant_id FROM retail_catalog.retail_gold.dim_product
    WHERE is_current = TRUE AND product_key <> -1
    GROUP BY variant_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_supplier_scd2_dup', COUNT(*)
FROM (
    SELECT supplier_id FROM retail_catalog.retail_gold.dim_supplier
    WHERE is_current = TRUE AND supplier_key <> -1
    GROUP BY supplier_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'dim_warehouse_scd2_dup', COUNT(*)
FROM (
    SELECT warehouse_id FROM retail_catalog.retail_gold.dim_warehouse
    WHERE is_current = TRUE AND warehouse_key <> -1
    GROUP BY warehouse_id HAVING COUNT(*) > 1
)
UNION ALL

-- 2. FINANCIAL & INVENTORY EQUATION PARITY (0 Violations Expected)
SELECT 'sales_net_equation', COUNT(*)
FROM retail_catalog.retail_gold.fact_sales
WHERE ROUND(gross_sales_amount - discount_amount - net_sales_amount, 2) <> 0
UNION ALL
SELECT 'goods_receipt_equation', COUNT(*)
FROM retail_catalog.retail_gold.fact_goods_receipt
WHERE ROUND((accepted_qty + damaged_qty) - received_qty, 3) <> 0
UNION ALL

-- 3. REFERENTIAL INTEGRITY / ORPHAN FK CHECK (0 Unknown Keys Expected)
SELECT 'fact_sales_orphan_customer', COUNT(*)
FROM retail_catalog.retail_gold.fact_sales WHERE customer_key = -1
UNION ALL
SELECT 'fact_sales_orphan_product', COUNT(*)
FROM retail_catalog.retail_gold.fact_sales WHERE product_key = -1
UNION ALL
SELECT 'fact_payment_orphan_customer', COUNT(*)
FROM retail_catalog.retail_gold.fact_payment_transaction WHERE customer_key = -1
UNION ALL
SELECT 'fact_shipment_orphan_carrier', COUNT(*)
FROM retail_catalog.retail_gold.fact_shipment WHERE carrier_key = -1;

-- 4. DATA SKEW DISTRIBUTION DIAGNOSTIC ON FACT_SALES
SELECT 
    COUNT(*) AS total_sales_lines,
    COUNT(DISTINCT customer_key) AS distinct_customers,
    MAX(cust_lines) AS max_lines_single_customer,
    ROUND(AVG(cust_lines), 2) AS avg_lines_per_customer
FROM (
    SELECT customer_key, COUNT(*) AS cust_lines
    FROM retail_catalog.retail_gold.fact_sales
    GROUP BY customer_key
);

-- COMMAND ----------

SELECT 'sales_net_tax_inclusive_equation' AS check_name, COUNT(*) AS violations
FROM retail_catalog.retail_gold.fact_sales
WHERE ROUND(gross_sales_amount - discount_amount + tax_amount - net_sales_amount, 2) <> 0;

-- COMMAND ----------

-- DBTITLE 1,checkup End to End
-- =====================================================================
-- STEP 1: BEFORE-TEST BASELINE SNAPSHOT
-- =====================================================================
SELECT '1_watermark_orders' AS metric, CONCAT(CAST(w.last_success_timestamp AS STRING), ' | key=', COALESCE(w.last_success_key, 'NULL')) AS val
FROM retail_catalog.retail_control.meta_watermark w
JOIN retail_catalog.retail_control.meta_table_config c ON w.table_config_id = c.table_config_id
WHERE c.source_table = 'orders'
UNION ALL
SELECT '2_silver_rejected_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_silver.silver_rejected_records
UNION ALL
SELECT '3_dim_customer_total_versions', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.dim_customer WHERE customer_key <> -1
UNION ALL
SELECT '4_dim_customer_active_keys', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.dim_customer WHERE is_current = TRUE AND customer_key <> -1
UNION ALL
SELECT '5_fact_sales_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT '6_fact_sales_net_revenue', CAST(ROUND(SUM(net_sales_amount), 2) AS STRING)
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT '7_fact_payment_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT '8_fact_shipment_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_shipment;

-- COMMAND ----------

-- DBTITLE 1,add curropt data to Volume
-- MAGIC %python
-- MAGIC from datetime import datetime, timezone
-- MAGIC
-- MAGIC landing_dir = "/Volumes/retail_catalog/retail_landing/retail_volume/landing/inventory_snapshots"
-- MAGIC archive_dir = "/Volumes/retail_catalog/retail_landing/retail_volume/archive/inventory_snapshots"
-- MAGIC
-- MAGIC # Read 2 sample rows from existing archived snapshot (or landing if present)
-- MAGIC src_dir = archive_dir if len(dbutils.fs.ls(archive_dir)) > 0 else landing_dir
-- MAGIC sample_df = spark.read.option("header", "true").csv(src_dir).limit(2)
-- MAGIC
-- MAGIC ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
-- MAGIC chaos_file_path = f"{landing_dir}/inventory_snapshot_{ts_tag}.csv"
-- MAGIC
-- MAGIC sample_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{landing_dir}/_tmp_{ts_tag}")
-- MAGIC csv_part = [f.path for f in dbutils.fs.ls(f"{landing_dir}/_tmp_{ts_tag}") if f.name.endswith(".csv")][0]
-- MAGIC dbutils.fs.cp(csv_part, chaos_file_path)
-- MAGIC dbutils.fs.rm(f"{landing_dir}/_tmp_{ts_tag}", recurse=True)
-- MAGIC
-- MAGIC print(f"✅ Dropped Volume Chaos Feed: {chaos_file_path}")

-- COMMAND ----------

-- =====================================================================
-- STEP 4: AFTER-TEST VERIFICATION & DELTA PROOF AUDIT
-- =====================================================================

-- A. Compare Updated Metrics Against Baseline
SELECT '1_watermark_orders' AS metric, CONCAT(CAST(w.last_success_timestamp AS STRING), ' | key=', COALESCE(w.last_success_key, 'NULL')) AS val
FROM retail_catalog.retail_control.meta_watermark w
JOIN retail_catalog.retail_control.meta_table_config c ON w.table_config_id = c.table_config_id
WHERE c.source_table = 'orders'
UNION ALL
SELECT '2_silver_rejected_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_silver.silver_rejected_records
UNION ALL
SELECT '3_dim_customer_total_versions', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.dim_customer WHERE customer_key <> -1
UNION ALL
SELECT '4_dim_customer_active_keys', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.dim_customer WHERE is_current = TRUE AND customer_key <> -1
UNION ALL
SELECT '5_fact_sales_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT '6_fact_sales_net_revenue', CAST(ROUND(SUM(net_sales_amount), 2) AS STRING)
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT '7_fact_payment_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT '8_fact_shipment_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_shipment;

-- B. Verify Volume File Ingestion & Auto-Archive Ledger
SELECT file_config_id, file_name, processing_status, processed_at
FROM retail_catalog.retail_control.processed_file_ledger
WHERE file_name LIKE '%20261207_123223%';

-- C. Verify SCD Type 2 History Split (Expired Old Versions + New Active Version)
SELECT customer_key, customer_id, full_name, phone, effective_from, effective_to, is_current
FROM retail_catalog.retail_gold.dim_customer
WHERE customer_id = '70000000-0000-4000-8000-000000000001'
ORDER BY effective_from;

-- D. Verify Corrupt Review Quarantined in Silver Rejects
SELECT silver_table, source_primary_key, reject_reason, rejected_at
FROM retail_catalog.retail_silver.silver_rejected_records
ORDER BY rejected_at DESC
LIMIT 5;

-- COMMAND ----------

SELECT '1_watermark_orders' AS metric, CONCAT(CAST(w.last_success_timestamp AS STRING), ' | key=', COALESCE(w.last_success_key, 'NULL')) AS val
FROM retail_catalog.retail_control.meta_watermark w
JOIN retail_catalog.retail_control.meta_table_config c ON w.table_config_id = c.table_config_id
WHERE c.source_table = 'orders'
UNION ALL
SELECT '2_silver_rejected_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_silver.silver_rejected_records
UNION ALL
SELECT '3_dim_customer_total_versions', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.dim_customer WHERE customer_key <> -1
UNION ALL
SELECT '4_dim_customer_active_keys', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.dim_customer WHERE is_current = TRUE AND customer_key <> -1
UNION ALL
SELECT '5_fact_sales_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT '6_fact_sales_net_revenue', CAST(ROUND(SUM(net_sales_amount), 2) AS STRING)
FROM retail_catalog.retail_gold.fact_sales
UNION ALL
SELECT '7_fact_payment_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_payment_transaction
UNION ALL
SELECT '8_fact_shipment_rows', CAST(COUNT(*) AS STRING)
FROM retail_catalog.retail_gold.fact_shipment;

-- COMMAND ----------

-- 1. Verify Unity Catalog Dynamic PII Masking (Non-privileged check)
SELECT customer_id, full_name, email, phone
FROM retail_catalog.retail_gold.dim_customer
WHERE is_current = TRUE AND customer_key <> -1
LIMIT 5;

-- 2. Verify Zero Orphaned Surrogate Keys (-1) in Core Facts
SELECT 'fact_sales_unknown_cust' AS check_name, COUNT(*) AS cnt
FROM retail_catalog.retail_gold.fact_sales WHERE customer_key = -1
UNION ALL
SELECT 'fact_sales_unknown_prod', COUNT(*)
FROM retail_catalog.retail_gold.fact_sales WHERE product_key = -1
UNION ALL
SELECT 'fact_shipment_unknown_carrier', COUNT(*)
FROM retail_catalog.retail_gold.fact_shipment WHERE carrier_key = -1;

-- 3. Verify Pipeline Audit Log Clean State (No Unresolved Failures)
SELECT pipeline_id, run_status, COUNT(*) AS runs
FROM retail_catalog.retail_control.meta_pipeline_run_log
GROUP BY pipeline_id, run_status
ORDER BY pipeline_id;

-- COMMAND ----------

-- 1. Verify All 29 Active Supabase Tables & Watermarks
SELECT 
    c.table_config_id,
    c.source_table,
    c.bronze_table,
    c.load_type,
    w.last_success_timestamp,
    w.last_success_key
FROM retail_catalog.retail_control.meta_table_config c
LEFT JOIN retail_catalog.retail_control.meta_watermark w
    ON c.table_config_id = w.table_config_id
WHERE c.is_active = TRUE
ORDER BY c.table_config_id;

-- 2. Verify All 5 Volume Feeds & Folder Paths
SELECT 
    file_config_id,
    file_dataset_name,
    volume_path,
    file_pattern,
    bronze_table,
    is_active
FROM retail_catalog.retail_control.meta_file_config
ORDER BY file_config_id;

-- 3. Verify Pipeline Execution Health (Zero Failures)
SELECT 
    pipeline_id,
    run_status,
    COUNT(*) AS total_runs,
    SUM(records_read) AS total_records_read,
    SUM(records_written) AS total_records_written,
    SUM(records_rejected) AS total_records_rejected
FROM retail_catalog.retail_control.meta_pipeline_run_log
GROUP BY pipeline_id, run_status
ORDER BY pipeline_id;

-- 4. Verify Gold Layer Integrity (0 SCD2 Violations & 0 Orphaned FKs)
SELECT 
    (SELECT COUNT(*) FROM (SELECT customer_id FROM retail_catalog.retail_gold.dim_customer WHERE is_current = TRUE GROUP BY customer_id HAVING COUNT(*) > 1)) AS scd2_cust_dups,
    (SELECT COUNT(*) FROM (SELECT variant_id FROM retail_catalog.retail_gold.dim_product WHERE is_current = TRUE GROUP BY variant_id HAVING COUNT(*) > 1)) AS scd2_prod_dups,
    (SELECT COUNT(*) FROM retail_catalog.retail_gold.fact_sales WHERE customer_key = -1 OR product_key = -1) AS orphaned_sales_fks,
    (SELECT COUNT(*) FROM retail_catalog.retail_silver.silver_rejected_records) AS quarantined_bad_rows;