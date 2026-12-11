-- Databricks notebook source
-- 1. Fix extra spaces in meta_file_config.file_pattern
UPDATE retail_catalog.retail_control.meta_file_config
SET file_pattern = REPLACE(file_pattern, '_ *', '_*');

-- 2. Add atomic claim/lease columns to processed_file_ledger
ALTER TABLE retail_catalog.retail_control.processed_file_ledger
ADD COLUMNS (
    claim_token STRING,
    lease_until TIMESTAMP,
    attempt_count INT,
    row_count BIGINT,
    updated_at TIMESTAMP
);

-- 3. Verify active tables & files in metadata
SELECT 'Tables' AS source_type, COUNT(*) AS cnt FROM retail_catalog.retail_control.meta_table_config WHERE is_active = TRUE
UNION ALL
SELECT 'Files', COUNT(*) FROM retail_catalog.retail_control.meta_file_config WHERE is_active = TRUE;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC print("=== 1. PROCESSED FILE LEDGER ===")
-- MAGIC display(spark.sql("""
-- MAGIC     SELECT file_config_id, file_name, row_count, processing_status, file_path, processed_at
-- MAGIC     FROM retail_catalog.retail_control.processed_file_ledger
-- MAGIC     ORDER BY file_config_id
-- MAGIC """))
-- MAGIC
-- MAGIC print("=== 2. BRONZE FILE TABLES ROW COUNTS & SAMPLES ===")
-- MAGIC file_tables = [
-- MAGIC     "bronze_file_supplier_master",
-- MAGIC     "bronze_file_supplier_catalogue",
-- MAGIC     "bronze_file_inventory_snapshots",
-- MAGIC     "bronze_file_carrier_reports",
-- MAGIC     "bronze_file_product_cost_updates"
-- MAGIC ]
-- MAGIC
-- MAGIC for tbl in file_tables:
-- MAGIC     full_tbl = f"retail_catalog.retail_bronze.{tbl}"
-- MAGIC     if spark.catalog.tableExists(full_tbl):
-- MAGIC         df = spark.table(full_tbl)
-- MAGIC         cnt = df.count()
-- MAGIC         print(f"\n--- {full_tbl} | ROW COUNT: {cnt} ---")
-- MAGIC         if cnt > 0:
-- MAGIC             display(df.limit(3))
-- MAGIC     else:
-- MAGIC         print(f"\n--- {full_tbl} | TABLE DOES NOT EXIST YET ---")

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.library.restartPython()

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import os
-- MAGIC import csv
-- MAGIC import pg8000
-- MAGIC from datetime import datetime, timezone
-- MAGIC
-- MAGIC # 1. Fetch real reference keys from Supabase so CSVs match operational data + include test discrepancies
-- MAGIC conn = pg8000.connect(
-- MAGIC     host="aws-1-ap-southeast-1.pooler.supabase.com",
-- MAGIC     port=5432,
-- MAGIC     database="postgres",
-- MAGIC     user="retail_databricks_reader.phpxkfombbslclhqayiy",
-- MAGIC     password=dbutils.secrets.get(scope="retail-project-scope", key="supabase-db-password"),
-- MAGIC     ssl_context=True,
-- MAGIC     timeout=20
-- MAGIC )
-- MAGIC cur = conn.cursor()
-- MAGIC
-- MAGIC cur.execute("SELECT supplier_id, supplier_name, email, phone, country_code, status FROM public.suppliers LIMIT 5")
-- MAGIC suppliers = cur.fetchall()
-- MAGIC
-- MAGIC cur.execute("""
-- MAGIC     SELECT pvs.supplier_id, pvs.supplier_sku, pv.sku, pv.variant_name, pvs.unit_cost, pvs.currency_code, pvs.minimum_order_qty, pvs.lead_time_days
-- MAGIC     FROM public.product_variant_suppliers pvs
-- MAGIC     JOIN public.product_variants pv ON pvs.variant_id = pv.variant_id
-- MAGIC     LIMIT 6
-- MAGIC """)
-- MAGIC pvs_rows = cur.fetchall()
-- MAGIC
-- MAGIC cur.execute("""
-- MAGIC     SELECT w.warehouse_code, pv.sku, i.available_qty, i.damaged_qty
-- MAGIC     FROM public.inventory i
-- MAGIC     JOIN public.warehouses w ON i.warehouse_id = w.warehouse_id
-- MAGIC     JOIN public.product_variants pv ON i.variant_id = pv.variant_id
-- MAGIC     LIMIT 6
-- MAGIC """)
-- MAGIC inv_rows = cur.fetchall()
-- MAGIC
-- MAGIC cur.execute("""
-- MAGIC     SELECT carrier_name, tracking_number, shipment_status
-- MAGIC     FROM public.shipments
-- MAGIC     WHERE tracking_number IS NOT NULL
-- MAGIC     LIMIT 4
-- MAGIC """)
-- MAGIC ship_rows = cur.fetchall()
-- MAGIC
-- MAGIC cur.close()
-- MAGIC conn.close()
-- MAGIC
-- MAGIC now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
-- MAGIC today_str = "20261127"
-- MAGIC base_landing = "/Volumes/retail_catalog/retail_landing/retail_volume/landing"
-- MAGIC
-- MAGIC def write_csv(folder, filename, headers, rows):
-- MAGIC     os.makedirs(f"{base_landing}/{folder}", exist_ok=True)
-- MAGIC     path = f"{base_landing}/{folder}/{filename}"
-- MAGIC     with open(path, "w", newline="", encoding="utf-8") as f:
-- MAGIC         writer = csv.writer(f)
-- MAGIC         writer.writerow(headers)
-- MAGIC         writer.writerows(rows)
-- MAGIC     print(f"[CREATED] {path} ({len(rows)} data rows)")
-- MAGIC
-- MAGIC # 1. Supplier Master (4 matched + 1 new unmatched supplier)
-- MAGIC sm_rows = [
-- MAGIC     [str(s[0]), s[1], s[2] or "ops@supplier.com", s[3] or "+91-9800000001", s[4], "Mumbai", s[5], now_iso]
-- MAGIC     for s in suppliers[:4]
-- MAGIC ] + [
-- MAGIC     ["EXT-SUP-999", "Apex Global Logistics Ltd", "contact@apexglobal.test", "+1-415-555-0199", "US", "San Francisco", "ACTIVE", now_iso]
-- MAGIC ]
-- MAGIC write_csv(
-- MAGIC     "supplier_master",
-- MAGIC     f"supplier_master_{today_str}.csv",
-- MAGIC     ["external_supplier_id", "supplier_name", "email", "phone", "country_code", "city", "supplier_status", "source_updated_at"],
-- MAGIC     sm_rows
-- MAGIC )
-- MAGIC
-- MAGIC # 2. Supplier Product Catalogue (5 rows)
-- MAGIC sc_rows = [
-- MAGIC     [str(r[0]), r[1] or f"SUP-{r[2]}", r[2], r[3], str(r[4]), r[5], str(r[6]), str(r[7]), "true", now_iso]
-- MAGIC     for r in pvs_rows[:5]
-- MAGIC ]
-- MAGIC write_csv(
-- MAGIC     "supplier_catalogue",
-- MAGIC     f"supplier_catalogue_{today_str}.csv",
-- MAGIC     ["external_supplier_id", "supplier_sku", "sku", "product_description", "unit_cost", "currency_code", "minimum_order_qty", "lead_time_days", "is_available", "source_updated_at"],
-- MAGIC     sc_rows
-- MAGIC )
-- MAGIC
-- MAGIC # 3. Warehouse Inventory Snapshot (4 exact match + 1 variance row for reconciliation testing)
-- MAGIC is_rows = []
-- MAGIC for idx, r in enumerate(inv_rows[:5]):
-- MAGIC     phys_qty = float(r[2]) + float(r[3])
-- MAGIC     if idx == 4:
-- MAGIC         phys_qty = max(0.0, phys_qty - 2.0)  # intentional 2-unit variance for Silver reconciliation
-- MAGIC     is_rows.append([
-- MAGIC         f"SNAP-{today_str}-{idx+1:03d}", "2026-11-27", r[0], r[1],
-- MAGIC         f"{phys_qty:.3f}", f"{float(r[3]):.3f}", "COMPLETED", now_iso
-- MAGIC     ])
-- MAGIC write_csv(
-- MAGIC     "inventory_snapshots",
-- MAGIC     f"inventory_snapshot_{today_str}.csv",
-- MAGIC     ["snapshot_id", "snapshot_date", "warehouse_code", "sku", "physical_quantity", "damaged_quantity", "counting_status", "source_updated_at"],
-- MAGIC     is_rows
-- MAGIC )
-- MAGIC
-- MAGIC # 4. Carrier Shipping Report (matched shipments + 1 unmatched tracking event)
-- MAGIC cr_rows = [
-- MAGIC     [r[0], r[1], f"EVT-{today_str}-{idx+1:03d}", "IN_TRANSIT", "Arrived at regional sort facility", "Bengaluru Hub", now_iso, now_iso, now_iso]
-- MAGIC     for idx, r in enumerate(ship_rows[:3])
-- MAGIC ] + [
-- MAGIC     ["FedEx", "UNMATCHED-FDX-88888", f"EVT-{today_str}-998", "DELAYED", "Weather hold at transit hub", "Delhi Hub", now_iso, now_iso, now_iso]
-- MAGIC ]
-- MAGIC write_csv(
-- MAGIC     "carrier_reports",
-- MAGIC     f"carrier_report_{today_str}.csv",
-- MAGIC     ["carrier_name", "tracking_number", "event_id", "event_status", "event_description", "event_location", "event_timestamp", "expected_delivery_at", "source_updated_at"],
-- MAGIC     cr_rows
-- MAGIC )
-- MAGIC
-- MAGIC # 5. Product Cost Updates (5 updated supplier quotes)
-- MAGIC pcu_rows = [
-- MAGIC     [str(r[0]), r[1] or f"SUP-{r[2]}", r[5], f"{round(float(r[4]) * 1.05, 2):.2f}", str(r[6]), str(r[7]), now_iso, now_iso]
-- MAGIC     for r in pvs_rows[:5]
-- MAGIC ]
-- MAGIC write_csv(
-- MAGIC     "product_cost_updates",
-- MAGIC     f"product_cost_updates_{today_str}.csv",
-- MAGIC     ["external_supplier_id", "supplier_sku", "currency_code", "updated_unit_cost", "minimum_order_qty", "lead_time_days", "effective_from", "source_updated_at"],
-- MAGIC     pcu_rows
-- MAGIC )

-- COMMAND ----------

-- 1. Verify File Ledger entries for 20261127
SELECT file_config_id, file_name, row_count, processing_status, processed_at
FROM retail_catalog.retail_control.processed_file_ledger
WHERE file_name LIKE '%20261127%'
ORDER BY file_config_id;

-- 2. Verify Bronze File table row counts
SELECT 'bronze_file_supplier_master' AS table_name, COUNT(*) AS rows FROM retail_catalog.retail_bronze.bronze_file_supplier_master
UNION ALL
SELECT 'bronze_file_supplier_catalogue', COUNT(*) FROM retail_catalog.retail_bronze.bronze_file_supplier_catalogue
UNION ALL
SELECT 'bronze_file_inventory_snapshots', COUNT(*) FROM retail_catalog.retail_bronze.bronze_file_inventory_snapshots
UNION ALL
SELECT 'bronze_file_carrier_reports', COUNT(*) FROM retail_catalog.retail_bronze.bronze_file_carrier_reports
UNION ALL
SELECT 'bronze_file_product_cost_updates', COUNT(*) FROM retail_catalog.retail_bronze.bronze_file_product_cost_updates;

-- COMMAND ----------

UPDATE retail_catalog.retail_control.meta_file_config
SET file_pattern = REPLACE(file_pattern, ' ', '')
WHERE source_id = 'SRC_VOLUME';

SELECT file_config_id, file_pattern, bronze_table
FROM retail_catalog.retail_control.meta_file_config
ORDER BY file_config_id;

-- COMMAND ----------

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
    CASE 
        WHEN pt.transaction_type = 'PAYMENT' AND pt.transaction_status = 'SUCCESS' THEN pt.transaction_amount
        WHEN pt.transaction_type = 'REVERSAL' AND pt.transaction_status IN ('SUCCESS', 'REVERSED') THEN -pt.transaction_amount
        ELSE 0.00
    END AS net_collected_amount
FROM retail_catalog.retail_gold.fact_payment_transaction pt
LEFT JOIN retail_catalog.retail_gold.dim_date d ON pt.transaction_date_key = d.date_key
LEFT JOIN retail_catalog.retail_gold.dim_customer c ON pt.customer_key = c.customer_key
LEFT JOIN retail_catalog.retail_gold.dim_payment_method pm ON pt.payment_method_key = pm.payment_method_key
LEFT JOIN retail_catalog.retail_gold.dim_currency cur ON pt.currency_key = cur.currency_key;

-- COMMAND ----------

-- 2. Inspect actual output of dim_customer & sem_sales_order_lines
SELECT 
    customer_id,
    full_name,
    email,
    phone
FROM retail_catalog.retail_gold.dim_customer
WHERE is_current = TRUE AND customer_key <> -1
LIMIT 5;