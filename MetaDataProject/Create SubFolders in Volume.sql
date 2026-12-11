-- Databricks notebook source
-- MAGIC %py
-- MAGIC
-- MAGIC
-- MAGIC
-- MAGIC # ==========================================
-- MAGIC # GLOBAL RETAIL DATA PLATFORM
-- MAGIC # VOLUME DIRECTORY SETUP
-- MAGIC # ==========================================
-- MAGIC
-- MAGIC base_path = "/Volumes/retail_catalog/retail_landing/retail_volume"
-- MAGIC
-- MAGIC source_folders = [
-- MAGIC     "supplier_master",
-- MAGIC     "supplier_catalogue",
-- MAGIC     "inventory_snapshots",
-- MAGIC     "carrier_reports",
-- MAGIC     "product_cost_updates"
-- MAGIC ]
-- MAGIC
-- MAGIC folder_types = [
-- MAGIC     "landing",
-- MAGIC     "archive",
-- MAGIC     "quarantine",
-- MAGIC     "checkpoints"
-- MAGIC ]
-- MAGIC
-- MAGIC for folder_type in folder_types:
-- MAGIC     for source in source_folders:
-- MAGIC
-- MAGIC         path = f"{base_path}/{folder_type}/{source}"
-- MAGIC
-- MAGIC         dbutils.fs.mkdirs(path)
-- MAGIC
-- MAGIC         print(f"Created: {path}")
-- MAGIC
-- MAGIC print("Retail Volume folder setup completed!")
-- MAGIC

-- COMMAND ----------

-- MAGIC %python
-- MAGIC
-- MAGIC base_path = "/Volumes/retail_catalog/retail_landing/retail_volume"
-- MAGIC
-- MAGIC for folder in ["landing", "archive", "quarantine", "checkpoints"]:
-- MAGIC     print(f"\n{folder.upper()}/")
-- MAGIC
-- MAGIC     for item in dbutils.fs.ls(f"{base_path}/{folder}"):
-- MAGIC         print("  └──", item.name)

-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_source_systems (
    source_id STRING NOT NULL,
    source_name STRING NOT NULL,
    source_type STRING NOT NULL,
    connection_reference STRING,
    source_description STRING,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
USING DELTA;


-- COMMAND ----------

INSERT INTO retail_catalog.retail_control.meta_source_systems
(
    source_id,
    source_name,
    source_type,
    connection_reference,
    source_description,
    is_active,
    created_at,
    updated_at
)
VALUES
(
    'SRC_SUPABASE',
    'Supabase PostgreSQL',
    'DATABASE',
    'supabase_postgres_readonly',
    'Canonical operational database containing 29 retail tables',
    TRUE,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
),
(
    'SRC_VOLUME',
    'Databricks Volume',
    'FILE',
    'databricks_retail_volume',
    'Five external CSV feeds stored in Databricks Volume',
    TRUE,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
);

-- COMMAND ----------

SELECT
    source_id,
    source_name,
    source_type,
    is_active
FROM retail_catalog.retail_control.meta_source_systems
ORDER BY source_id;

-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_table_config (
    table_config_id STRING NOT NULL,
    source_id STRING NOT NULL,
    pipeline_id STRING NOT NULL,
    source_schema STRING,
    source_table STRING NOT NULL,
    bronze_schema STRING NOT NULL,
    bronze_table STRING NOT NULL,
    load_type STRING NOT NULL,
    primary_key_columns ARRAY<STRING>,
    watermark_column STRING,
    overlap_minutes INT,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
USING DELTA;


-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_column_config (
    column_config_id STRING NOT NULL,
    table_config_id STRING NOT NULL,
    source_column STRING NOT NULL,
    target_column STRING NOT NULL,
    source_data_type STRING,
    target_data_type STRING,
    is_primary_key BOOLEAN,
    is_nullable BOOLEAN,
    is_watermark BOOLEAN,
    is_active BOOLEAN,
    created_at TIMESTAMP
)
USING DELTA;


-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_pipeline_config (
    pipeline_id STRING NOT NULL,
    pipeline_name STRING NOT NULL,
    pipeline_type STRING NOT NULL,
    source_id STRING NOT NULL,
    schedule_type STRING NOT NULL,
    schedule_expression STRING,
    notebook_path STRING,
    max_retries INT,
    retry_interval_minutes INT,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
)
USING DELTA;



-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_watermark (
    watermark_id STRING NOT NULL,
    table_config_id STRING NOT NULL,
    last_success_timestamp TIMESTAMP,
    last_success_key STRING,
    last_batch_id STRING,
    updated_at TIMESTAMP
)
USING DELTA;


-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_pipeline_run_log (
    run_id STRING NOT NULL,
    pipeline_id STRING NOT NULL,
    table_config_id STRING,
    batch_id STRING,
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    run_status STRING,
    records_read BIGINT,
    records_written BIGINT,
    records_rejected BIGINT,
    error_message STRING,
    retry_number INT,
    created_at TIMESTAMP
)
USING DELTA;



-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_data_quality_rules (
    rule_id STRING NOT NULL,
    table_config_id STRING NOT NULL,
    rule_name STRING NOT NULL,
    column_name STRING,
    rule_type STRING NOT NULL,
    rule_expression STRING,
    severity STRING NOT NULL,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL
)
USING DELTA;



-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_data_quality_results (
    result_id STRING NOT NULL,
    rule_id STRING NOT NULL,
    run_id STRING NOT NULL,
    batch_id STRING,
    evaluated_at TIMESTAMP,
    total_records BIGINT,
    failed_records BIGINT,
    passed_records BIGINT,
    result_status STRING,
    failure_details STRING
)
USING DELTA;


-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_file_config (
    file_config_id STRING NOT NULL,
    source_id STRING NOT NULL,
    file_dataset_name STRING NOT NULL,
    volume_path STRING NOT NULL,
    file_format STRING NOT NULL,
    file_pattern STRING NOT NULL,
    delimiter STRING,
    header_present BOOLEAN,
    schema_location STRING,
    bronze_table STRING NOT NULL,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL
)
USING DELTA;


-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.meta_api_config (
    api_config_id STRING NOT NULL,
    source_id STRING NOT NULL,
    api_name STRING NOT NULL,
    base_url STRING,
    endpoint STRING,
    http_method STRING,
    request_parameters MAP<STRING, STRING>,
    response_format STRING,
    bronze_table STRING,
    pagination_type STRING,
    is_active BOOLEAN NOT NULL,
    created_at TIMESTAMP NOT NULL
)
USING DELTA;


-- COMMAND ----------


CREATE TABLE IF NOT EXISTS retail_catalog.retail_control.processed_file_ledger (
    file_record_id STRING NOT NULL,
    file_config_id STRING NOT NULL,
    file_name STRING NOT NULL,
    file_path STRING NOT NULL,
    file_size BIGINT,
    file_modified_at TIMESTAMP,
    file_hash STRING,
    batch_id STRING,
    processing_status STRING NOT NULL,
    processed_at TIMESTAMP,
    error_message STRING
)
USING DELTA;


-- COMMAND ----------

SHOW TABLES IN retail_catalog.retail_control;

-- COMMAND ----------

INSERT INTO retail_catalog.retail_control.meta_file_config (
    file_config_id,
    source_id,
    file_dataset_name,
    volume_path,
    file_format,
    file_pattern,
    delimiter,
    header_present,
    schema_location,
    bronze_table,
    is_active,
    created_at
)
VALUES
(
    'FILE_SUPPLIER_MASTER',
    'SRC_VOLUME',
    'Supplier Master',
    '/Volumes/retail_catalog/retail_landing/retail_volume/landing/supplier_master/',
    'CSV',
    'supplier_master_*.csv',
    ',',
    TRUE,
    NULL,
    'bronze_file_supplier_master',
    TRUE,
    CURRENT_TIMESTAMP()
),
(
    'FILE_SUPPLIER_CATALOGUE',
    'SRC_VOLUME',
    'Supplier Product Catalogue',
    '/Volumes/retail_catalog/retail_landing/retail_volume/landing/supplier_catalogue/',
    'CSV',
    'supplier_catalogue_*.csv',
    ',',
    TRUE,
    NULL,
    'bronze_file_supplier_catalogue',
    TRUE,
    CURRENT_TIMESTAMP()
),
(
    'FILE_INVENTORY_SNAPSHOT',
    'SRC_VOLUME',
    'Warehouse Inventory Snapshot',
    '/Volumes/retail_catalog/retail_landing/retail_volume/landing/inventory_snapshots/',
    'CSV',
    'inventory_snapshot_*.csv',
    ',',
    TRUE,
    NULL,
    'bronze_file_inventory_snapshots',
    TRUE,
    CURRENT_TIMESTAMP()
),
(
    'FILE_CARRIER_REPORT',
    'SRC_VOLUME',
    'Carrier Shipping Report',
    '/Volumes/retail_catalog/retail_landing/retail_volume/landing/carrier_reports/',
    'CSV',
    'carrier_report_*.csv',
    ',',
    TRUE,
    NULL,
    'bronze_file_carrier_reports',
    TRUE,
    CURRENT_TIMESTAMP()
),
(
    'FILE_PRODUCT_COST_UPDATES',
    'SRC_VOLUME',
    'Product Cost Updates',
    '/Volumes/retail_catalog/retail_landing/retail_volume/landing/product_cost_updates/',
    'CSV',
    'product_cost_updates_*.csv',
    ',',
    TRUE,
    NULL,
    'bronze_file_product_cost_updates',
    TRUE,
    CURRENT_TIMESTAMP()
);

-- COMMAND ----------

SELECT
    file_config_id,
    file_dataset_name,
    file_pattern,
    bronze_table,
    is_active
FROM retail_catalog.retail_control.meta_file_config
ORDER BY file_config_id;

-- COMMAND ----------

INSERT INTO retail_catalog.retail_control.meta_pipeline_config (
    pipeline_id,
    pipeline_name,
    pipeline_type,
    source_id,
    schedule_type,
    schedule_expression,
    notebook_path,
    max_retries,
    retry_interval_minutes,
    is_active,
    created_at,
    updated_at
)
VALUES (
    'PIPE_SUPABASE_RETAIL',
    'Supabase Retail Database Ingestion',
    'DATABASE',
    'SRC_SUPABASE',
    'MANUAL',
    NULL,
    NULL,
    NULL,
    NULL,
    TRUE,
    CURRENT_TIMESTAMP(),
    CURRENT_TIMESTAMP()
);

-- COMMAND ----------

SELECT COUNT(*) AS configured_tables
FROM retail_catalog.retail_control.meta_table_config;

-- COMMAND ----------

INSERT INTO retail_catalog.retail_control.meta_table_config (
    table_config_id,
    source_id,
    pipeline_id,
    source_schema,
    source_table,
    bronze_schema,
    bronze_table,
    load_type,
    primary_key_columns,
    watermark_column,
    overlap_minutes,
    is_active,
    created_at,
    updated_at
)
VALUES
('TBL_CUSTOMERS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'customers', 'retail_bronze', 'bronze_neon_customers', 'INCREMENTAL', ARRAY('customer_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_CUSTOMER_ADDRESSES', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'customer_addresses', 'retail_bronze', 'bronze_neon_customer_addresses', 'INCREMENTAL', ARRAY('address_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_CATEGORIES', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'categories', 'retail_bronze', 'bronze_neon_categories', 'INCREMENTAL', ARRAY('category_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_BRANDS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'brands', 'retail_bronze', 'bronze_neon_brands', 'INCREMENTAL', ARRAY('brand_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PRODUCTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'products', 'retail_bronze', 'bronze_neon_products', 'INCREMENTAL', ARRAY('product_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PRODUCT_VARIANTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'product_variants', 'retail_bronze', 'bronze_neon_product_variants', 'INCREMENTAL', ARRAY('variant_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_VARIANT_PRICES', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'variant_prices', 'retail_bronze', 'bronze_neon_variant_prices', 'INCREMENTAL', ARRAY('price_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_SUPPLIERS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'suppliers', 'retail_bronze', 'bronze_neon_suppliers', 'INCREMENTAL', ARRAY('supplier_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PRODUCT_VARIANT_SUPPLIERS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'product_variant_suppliers', 'retail_bronze', 'bronze_neon_product_variant_sup', 'INCREMENTAL', ARRAY('id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PURCHASE_ORDERS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'purchase_orders', 'retail_bronze', 'bronze_neon_purchase_orders', 'INCREMENTAL', ARRAY('purchase_order_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PURCHASE_ORDER_ITEMS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'purchase_order_items', 'retail_bronze', 'bronze_neon_purchase_order_items', 'INCREMENTAL', ARRAY('po_item_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_GOODS_RECEIPTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'goods_receipts', 'retail_bronze', 'bronze_neon_goods_receipts', 'INCREMENTAL', ARRAY('goods_receipt_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_GOODS_RECEIPT_ITEMS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'goods_receipt_items', 'retail_bronze', 'bronze_neon_goods_receipt_items', 'INCREMENTAL', ARRAY('receipt_item_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_WAREHOUSES', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'warehouses', 'retail_bronze', 'bronze_neon_warehouses', 'INCREMENTAL', ARRAY('warehouse_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_INVENTORY', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'inventory', 'retail_bronze', 'bronze_neon_inventory', 'INCREMENTAL', ARRAY('inventory_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_STOCK_MOVEMENTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'stock_movements', 'retail_bronze', 'bronze_neon_stock_movements', 'APPEND', ARRAY('movement_id'), 'movement_timestamp', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_ORDERS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'orders', 'retail_bronze', 'bronze_neon_orders', 'INCREMENTAL', ARRAY('order_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_ORDER_ITEMS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'order_items', 'retail_bronze', 'bronze_neon_order_items', 'INCREMENTAL', ARRAY('order_item_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_COUPONS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'coupons', 'retail_bronze', 'bronze_neon_coupons', 'INCREMENTAL', ARRAY('coupon_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_ORDER_DISCOUNTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'order_discounts', 'retail_bronze', 'bronze_neon_order_discounts', 'APPEND', ARRAY('order_discount_id'), 'created_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PAYMENTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'payments', 'retail_bronze', 'bronze_neon_payments', 'INCREMENTAL', ARRAY('payment_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PAYMENT_TRANSACTIONS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'payment_transactions', 'retail_bronze', 'bronze_neon_payment_transactions', 'APPEND', ARRAY('transaction_id'), 'transaction_timestamp', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_RETURNS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'returns', 'retail_bronze', 'bronze_neon_returns', 'INCREMENTAL', ARRAY('return_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_RETURN_ITEMS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'return_items', 'retail_bronze', 'bronze_neon_return_items', 'APPEND', ARRAY('return_item_id'), 'created_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_REFUNDS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'refunds', 'retail_bronze', 'bronze_neon_refunds', 'INCREMENTAL', ARRAY('refund_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_SHIPMENTS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'shipments', 'retail_bronze', 'bronze_neon_shipments', 'INCREMENTAL', ARRAY('shipment_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_SHIPMENT_ITEMS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'shipment_items', 'retail_bronze', 'bronze_neon_shipment_items', 'APPEND', ARRAY('shipment_item_id'), 'created_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_SHIPMENT_TRACKING', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'shipment_tracking', 'retail_bronze', 'bronze_neon_shipment_tracking', 'APPEND', ARRAY('tracking_event_id'), 'event_timestamp', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

('TBL_PRODUCT_REVIEWS', 'SRC_SUPABASE', 'PIPE_SUPABASE_RETAIL', 'public', 'product_reviews', 'retail_bronze', 'bronze_neon_product_reviews', 'INCREMENTAL', ARRAY('review_id'), 'updated_at', NULL, TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());

-- COMMAND ----------

SELECT
    COUNT(*) AS configured_tables,
    COUNT(DISTINCT source_table) AS unique_source_tables,
    COUNT(DISTINCT bronze_table) AS unique_bronze_tables
FROM retail_catalog.retail_control.meta_table_config;

-- COMMAND ----------

INSERT INTO retail_catalog.retail_control.meta_watermark (
    watermark_id,
    table_config_id,
    last_success_timestamp,
    last_success_key,
    last_batch_id,
    updated_at
)
SELECT
    CONCAT('WM_', t.table_config_id),
    t.table_config_id,
    CAST(NULL AS TIMESTAMP),
    CAST(NULL AS STRING),
    CAST(NULL AS STRING),
    CURRENT_TIMESTAMP()
FROM retail_catalog.retail_control.meta_table_config t
LEFT ANTI JOIN retail_catalog.retail_control.meta_watermark w
    ON t.table_config_id = w.table_config_id
WHERE t.source_id = 'SRC_SUPABASE';

-- COMMAND ----------

SELECT
    source_table,
    bronze_table,
    load_type,
    primary_key_columns,
    watermark_column,
    overlap_minutes,
    is_active
FROM retail_catalog.retail_control.meta_table_config
WHERE source_id = 'SRC_SUPABASE'
ORDER BY source_table;

-- COMMAND ----------

SELECT
    COUNT(*) AS existing_column_configs,
    COUNT(DISTINCT table_config_id) AS configured_tables
FROM retail_catalog.retail_control.meta_column_config;

-- COMMAND ----------

SELECT
    table_config_id,
    source_table,
    bronze_schema,
    bronze_table,
    primary_key_columns,
    watermark_column
FROM retail_catalog.retail_control.meta_table_config
WHERE source_id = 'SRC_SUPABASE'
ORDER BY source_table;

-- COMMAND ----------

-- MAGIC %py
-- MAGIC metadata_path = "/Volumes/retail_catalog/retail_landing/retail_volume/landing/metadata/supabase_column_metadata.csv"
-- MAGIC
-- MAGIC display(dbutils.fs.ls(metadata_path))

-- COMMAND ----------

-- MAGIC %py
-- MAGIC metadata_path = "/Volumes/retail_catalog/retail_landing/retail_volume/landing/metadata/supabase_column_metadata.csv"
-- MAGIC
-- MAGIC df_metadata = (
-- MAGIC     spark.read
-- MAGIC     .option("header", True)
-- MAGIC     .option("inferSchema", False)
-- MAGIC     .option("encoding", "UTF-8")
-- MAGIC     .csv(metadata_path)
-- MAGIC )
-- MAGIC
-- MAGIC print("Total columns:", df_metadata.count())
-- MAGIC print("Unique tables:", df_metadata.select("table_name").distinct().count())
-- MAGIC
-- MAGIC display(df_metadata)

-- COMMAND ----------

-- MAGIC %py
-- MAGIC
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC # Read existing table configuration
-- MAGIC table_config_df = spark.table(
-- MAGIC     "retail_catalog.retail_control.meta_table_config"
-- MAGIC ).filter(F.col("is_active") == True)
-- MAGIC
-- MAGIC # Map source metadata to table configuration
-- MAGIC mapped_df = (
-- MAGIC     df_metadata.alias("src")
-- MAGIC     .join(
-- MAGIC         table_config_df.alias("cfg"),
-- MAGIC         F.col("src.table_name") == F.col("cfg.source_table"),
-- MAGIC         "left"
-- MAGIC     )
-- MAGIC     .withColumn(
-- MAGIC         "column_config_id",
-- MAGIC         F.concat(
-- MAGIC             F.lit("COL_"),
-- MAGIC             F.upper(F.col("src.table_name")),
-- MAGIC             F.lit("_"),
-- MAGIC             F.upper(F.col("src.column_name"))
-- MAGIC         )
-- MAGIC     )
-- MAGIC     .withColumn("source_column", F.col("src.column_name"))
-- MAGIC     .withColumn("target_column", F.col("src.column_name"))
-- MAGIC     .withColumn("source_data_type", F.col("src.data_type"))
-- MAGIC     .withColumn(
-- MAGIC         "target_data_type",
-- MAGIC         F.when(F.col("src.udt_name") == "uuid", "STRING")
-- MAGIC          .when(F.col("src.udt_name").isin("varchar", "text", "bpchar", "jsonb"), "STRING")
-- MAGIC          .when(F.col("src.udt_name") == "bool", "BOOLEAN")
-- MAGIC          .when(F.col("src.udt_name") == "timestamptz", "TIMESTAMP")
-- MAGIC          .when(F.col("src.udt_name") == "int2", "SMALLINT")
-- MAGIC          .when(F.col("src.udt_name") == "int4", "INT")
-- MAGIC          .when(F.col("src.udt_name") == "numeric", "STRING")
-- MAGIC          .otherwise("REVIEW_REQUIRED")
-- MAGIC     )
-- MAGIC     .withColumn(
-- MAGIC         "is_primary_key",
-- MAGIC         F.array_contains(F.col("cfg.primary_key_columns"), F.col("src.column_name"))
-- MAGIC     )
-- MAGIC     .withColumn("is_nullable", F.col("src.is_nullable") == "YES")
-- MAGIC     .withColumn(
-- MAGIC         "is_watermark",
-- MAGIC         F.col("src.column_name") == F.col("cfg.watermark_column")
-- MAGIC     )
-- MAGIC     .withColumn("is_active", F.lit(True))
-- MAGIC     .withColumn("created_at", F.current_timestamp())
-- MAGIC     .select(
-- MAGIC         "column_config_id",
-- MAGIC         "cfg.table_config_id",
-- MAGIC         "source_column",
-- MAGIC         "target_column",
-- MAGIC         "source_data_type",
-- MAGIC         "target_data_type",
-- MAGIC         "is_primary_key",
-- MAGIC         "is_nullable",
-- MAGIC         "is_watermark",
-- MAGIC         "is_active",
-- MAGIC         "created_at"
-- MAGIC     )
-- MAGIC )
-- MAGIC
-- MAGIC # Validation
-- MAGIC print("Total mapped columns:", mapped_df.count())
-- MAGIC print("Unmapped table configurations:", mapped_df.filter(F.col("table_config_id").isNull()).count())
-- MAGIC print("Duplicate column IDs:", mapped_df.groupBy("column_config_id").count().filter("count > 1").count())
-- MAGIC print("Types requiring review:", mapped_df.filter(F.col("target_data_type") == "REVIEW_REQUIRED").count())
-- MAGIC
-- MAGIC display(mapped_df.orderBy("table_config_id", "source_column"))

-- COMMAND ----------

-- MAGIC %py
-- MAGIC
-- MAGIC from delta.tables import DeltaTable
-- MAGIC
-- MAGIC target_table = "retail_catalog.retail_control.meta_column_config"
-- MAGIC
-- MAGIC # Register validated mapping as a temporary view
-- MAGIC mapped_df.createOrReplaceTempView("validated_column_metadata")
-- MAGIC
-- MAGIC # Insert new records and update existing records
-- MAGIC spark.sql(f"""
-- MAGIC MERGE INTO {target_table} AS target
-- MAGIC USING validated_column_metadata AS source
-- MAGIC ON target.column_config_id = source.column_config_id
-- MAGIC
-- MAGIC WHEN MATCHED THEN UPDATE SET
-- MAGIC     target.table_config_id = source.table_config_id,
-- MAGIC     target.source_column = source.source_column,
-- MAGIC     target.target_column = source.target_column,
-- MAGIC     target.source_data_type = source.source_data_type,
-- MAGIC     target.target_data_type = source.target_data_type,
-- MAGIC     target.is_primary_key = source.is_primary_key,
-- MAGIC     target.is_nullable = source.is_nullable,
-- MAGIC     target.is_watermark = source.is_watermark,
-- MAGIC     target.is_active = source.is_active
-- MAGIC
-- MAGIC WHEN NOT MATCHED THEN INSERT (
-- MAGIC     column_config_id,
-- MAGIC     table_config_id,
-- MAGIC     source_column,
-- MAGIC     target_column,
-- MAGIC     source_data_type,
-- MAGIC     target_data_type,
-- MAGIC     is_primary_key,
-- MAGIC     is_nullable,
-- MAGIC     is_watermark,
-- MAGIC     is_active,
-- MAGIC     created_at
-- MAGIC )
-- MAGIC VALUES (
-- MAGIC     source.column_config_id,
-- MAGIC     source.table_config_id,
-- MAGIC     source.source_column,
-- MAGIC     source.target_column,
-- MAGIC     source.source_data_type,
-- MAGIC     source.target_data_type,
-- MAGIC     source.is_primary_key,
-- MAGIC     source.is_nullable,
-- MAGIC     source.is_watermark,
-- MAGIC     source.is_active,
-- MAGIC     source.created_at
-- MAGIC )
-- MAGIC """)
-- MAGIC
-- MAGIC print("Column metadata merge completed.")

-- COMMAND ----------

SELECT
    COUNT(*) AS total_columns,
    COUNT(DISTINCT table_config_id) AS configured_tables,
    SUM(CASE WHEN is_primary_key THEN 1 ELSE 0 END) AS primary_key_columns,
    SUM(CASE WHEN is_watermark THEN 1 ELSE 0 END) AS watermark_columns
FROM retail_catalog.retail_control.meta_column_config;

-- COMMAND ----------

-- MAGIC %python
-- MAGIC dbutils.secrets.listScopes()

-- COMMAND ----------

-- MAGIC %py
-- MAGIC
-- MAGIC pip install pg8000

-- COMMAND ----------

-- MAGIC %python
-- MAGIC import pg8000
-- MAGIC import pandas as pd
-- MAGIC from datetime import datetime, timezone
-- MAGIC
-- MAGIC # 1. Connect to Supabase (using your verified Secret Scope)
-- MAGIC conn = pg8000.connect(
-- MAGIC     host="aws-1-ap-southeast-1.pooler.supabase.com",
-- MAGIC     port=5432,
-- MAGIC     database="postgres",
-- MAGIC     user="retail_databricks_reader.phpxkfombbslclhqayiy",
-- MAGIC     password=dbutils.secrets.get(scope="retail-project-scope", key="supabase-db-password"),
-- MAGIC     ssl_context=True,
-- MAGIC     timeout=30
-- MAGIC )
-- MAGIC
-- MAGIC def query_to_df(sql):
-- MAGIC     cur = conn.cursor()
-- MAGIC     cur.execute(sql)
-- MAGIC     rows = cur.fetchall()
-- MAGIC     cols = [d[0] for d in cur.description]
-- MAGIC     cur.close()
-- MAGIC     return pd.DataFrame(rows, columns=cols)
-- MAGIC
-- MAGIC try:
-- MAGIC     df_suppliers = query_to_df("SELECT supplier_id::text, supplier_name, email, country_code, status FROM public.suppliers")
-- MAGIC     df_pvs       = query_to_df("""
-- MAGIC         SELECT s.supplier_name, pv.sku, pvs.supplier_sku, pvs.unit_cost, 
-- MAGIC                pvs.currency_code, pvs.lead_time_days, pvs.minimum_order_qty
-- MAGIC         FROM public.product_variant_suppliers pvs
-- MAGIC         JOIN public.suppliers s ON pvs.supplier_id = s.supplier_id
-- MAGIC         JOIN public.product_variants pv ON pvs.variant_id = pv.variant_id
-- MAGIC     """)
-- MAGIC     df_inv       = query_to_df("""
-- MAGIC         SELECT w.warehouse_code, pv.sku, i.available_qty, i.reserved_qty, i.damaged_qty
-- MAGIC         FROM public.inventory i
-- MAGIC         JOIN public.warehouses w ON i.warehouse_id = w.warehouse_id
-- MAGIC         JOIN public.product_variants pv ON i.variant_id = pv.variant_id
-- MAGIC         LIMIT 30
-- MAGIC     """)
-- MAGIC     df_shipments = query_to_df("""
-- MAGIC         SELECT carrier_name, tracking_number, shipment_status, expected_delivery_at
-- MAGIC         FROM public.shipments
-- MAGIC         WHERE tracking_number IS NOT NULL
-- MAGIC     """)
-- MAGIC finally:
-- MAGIC     conn.close()
-- MAGIC
-- MAGIC vol_landing = "/Volumes/retail_catalog/retail_landing/retail_volume/landing"
-- MAGIC date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
-- MAGIC now_iso  = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
-- MAGIC
-- MAGIC # Feed 1: supplier_master_YYYYMMDD.csv
-- MAGIC f1 = pd.DataFrame({
-- MAGIC     "external_supplier_id": [f"EXT-SUP-{str(i+1).zfill(3)}" for i in range(len(df_suppliers))],
-- MAGIC     "supplier_name": df_suppliers["supplier_name"],
-- MAGIC     "contact_email": df_suppliers["email"].fillna("ops@supplier.com"),
-- MAGIC     "country_code": df_suppliers["country_code"].str.strip(),
-- MAGIC     "payment_terms": ["NET_30"] * len(df_suppliers),
-- MAGIC     "status": df_suppliers["status"],
-- MAGIC     "source_updated_at": now_iso
-- MAGIC })
-- MAGIC f1.to_csv(f"{vol_landing}/supplier_master/supplier_master_{date_str}.csv", index=False)
-- MAGIC
-- MAGIC # Feed 2: supplier_catalogue_YYYYMMDD.csv
-- MAGIC sup_id_map = dict(zip(f1["supplier_name"], f1["external_supplier_id"]))
-- MAGIC f2 = pd.DataFrame({
-- MAGIC     "external_supplier_id": df_pvs["supplier_name"].map(sup_id_map),
-- MAGIC     "supplier_sku": df_pvs["supplier_sku"].fillna("SUP-SKU-" + df_pvs["sku"]),
-- MAGIC     "canonical_sku": df_pvs["sku"],
-- MAGIC     "quoted_unit_cost": df_pvs["unit_cost"].astype(float),
-- MAGIC     "currency_code": df_pvs["currency_code"].str.strip(),
-- MAGIC     "lead_time_days": df_pvs["lead_time_days"],
-- MAGIC     "minimum_order_qty": df_pvs["minimum_order_qty"].astype(float),
-- MAGIC     "source_updated_at": now_iso
-- MAGIC })
-- MAGIC f2.to_csv(f"{vol_landing}/supplier_catalogue/supplier_catalogue_{date_str}.csv", index=False)
-- MAGIC
-- MAGIC # Feed 3: inventory_snapshot_YYYYMMDD.csv (with 2 intentional variances for Silver Reconciliation)
-- MAGIC phys_qty = (df_inv["available_qty"].astype(float) + df_inv["reserved_qty"].astype(float) + df_inv["damaged_qty"].astype(float)).copy()
-- MAGIC if len(phys_qty) >= 2:
-- MAGIC     phys_qty.iloc[0] -= 3.0  # Shrinkage variance
-- MAGIC     phys_qty.iloc[1] += 2.0  # Overage variance
-- MAGIC
-- MAGIC f3 = pd.DataFrame({
-- MAGIC     "snapshot_id": [f"SNAP-{date_str}-{str(i+1).zfill(4)}" for i in range(len(df_inv))],
-- MAGIC     "snapshot_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
-- MAGIC     "warehouse_code": df_inv["warehouse_code"],
-- MAGIC     "sku": df_inv["sku"],
-- MAGIC     "physical_quantity": phys_qty,
-- MAGIC     "damaged_quantity": df_inv["damaged_qty"].astype(float),
-- MAGIC     "counting_status": ["COMPLETED"] * len(df_inv),
-- MAGIC     "source_updated_at": now_iso
-- MAGIC })
-- MAGIC f3.to_csv(f"{vol_landing}/inventory_snapshots/inventory_snapshot_{date_str}.csv", index=False)
-- MAGIC
-- MAGIC # Feed 4: carrier_report_YYYYMMDD.csv (with 1 unmatched tracking number for Reconciliation)
-- MAGIC f4_rows = []
-- MAGIC for idx, row in df_shipments.iterrows():
-- MAGIC     f4_rows.append({
-- MAGIC         "carrier_name": row["carrier_name"],
-- MAGIC         "tracking_number": row["tracking_number"],
-- MAGIC         "event_id": f"EVT-{date_str}-{idx+100}",
-- MAGIC         "event_status": row["shipment_status"],
-- MAGIC         "event_description": f"Carrier scan: {row['shipment_status']}",
-- MAGIC         "event_location": "Regional Hub",
-- MAGIC         "event_timestamp": now_iso,
-- MAGIC         "expected_delivery_at": str(row["expected_delivery_at"]),
-- MAGIC         "source_updated_at": now_iso
-- MAGIC     })
-- MAGIC f4_rows.append({
-- MAGIC     "carrier_name": "DHL",
-- MAGIC     "tracking_number": "UNMATCHED-TRACK-99999",
-- MAGIC     "event_id": f"EVT-{date_str}-999",
-- MAGIC     "event_status": "IN_TRANSIT",
-- MAGIC     "event_description": "Hub scan - unknown shipment",
-- MAGIC     "event_location": "Mumbai Hub",
-- MAGIC     "event_timestamp": now_iso,
-- MAGIC     "expected_delivery_at": now_iso,
-- MAGIC     "source_updated_at": now_iso
-- MAGIC })
-- MAGIC pd.DataFrame(f4_rows).to_csv(f"{vol_landing}/carrier_reports/carrier_report_{date_str}.csv", index=False)
-- MAGIC
-- MAGIC # Feed 5: product_cost_updates_YYYYMMDD.csv
-- MAGIC f5 = pd.DataFrame({
-- MAGIC     "external_supplier_id": f2["external_supplier_id"].head(15),
-- MAGIC     "supplier_sku": f2["supplier_sku"].head(15),
-- MAGIC     "currency_code": f2["currency_code"].head(15),
-- MAGIC     "updated_unit_cost": (f2["quoted_unit_cost"].head(15) * 1.05).round(2),
-- MAGIC     "minimum_order_qty": f2["minimum_order_qty"].head(15),
-- MAGIC     "lead_time_days": f2["lead_time_days"].head(15),
-- MAGIC     "effective_from": now_iso,
-- MAGIC     "source_updated_at": now_iso
-- MAGIC })
-- MAGIC f5.to_csv(f"{vol_landing}/product_cost_updates/product_cost_updates_{date_str}.csv", index=False)
-- MAGIC
-- MAGIC print("All 5 Volume CSV files generated successfully!")
-- MAGIC for feed in ["supplier_master", "supplier_catalogue", "inventory_snapshots", "carrier_reports", "product_cost_updates"]:
-- MAGIC     files = dbutils.fs.ls(f"{vol_landing}/{feed}")
-- MAGIC     print(f"  {feed}/ -> {[f.name for f in files]}")

-- COMMAND ----------

-- 1. Set 15-minute overlap window on all 29 Supabase tables
UPDATE retail_catalog.retail_control.meta_table_config
SET overlap_minutes = 15,
    updated_at = CURRENT_TIMESTAMP()
WHERE source_id = 'SRC_SUPABASE'
  AND overlap_minutes IS NULL;

-- 2. Set Auto Loader checkpoint/schema_location on all 5 Volume CSV feeds
UPDATE retail_catalog.retail_control.meta_file_config
SET schema_location = CASE file_config_id
    WHEN 'FILE_SUPPLIER_MASTER'      THEN '/Volumes/retail_catalog/retail_landing/retail_volume/checkpoints/supplier_master'
    WHEN 'FILE_SUPPLIER_CATALOGUE'   THEN '/Volumes/retail_catalog/retail_landing/retail_volume/checkpoints/supplier_catalogue'
    WHEN 'FILE_INVENTORY_SNAPSHOT'   THEN '/Volumes/retail_catalog/retail_landing/retail_volume/checkpoints/inventory_snapshots'
    WHEN 'FILE_CARRIER_REPORT'       THEN '/Volumes/retail_catalog/retail_landing/retail_volume/checkpoints/carrier_reports'
    WHEN 'FILE_PRODUCT_COST_UPDATES' THEN '/Volumes/retail_catalog/retail_landing/retail_volume/checkpoints/product_cost_updates'
END
WHERE source_id = 'SRC_VOLUME';

-- COMMAND ----------

-- MAGIC %python
-- MAGIC tables = spark.sql("SHOW TABLES IN retail_catalog.retail_control").collect()
-- MAGIC
-- MAGIC print(f"Total metadata/control tables found: {len(tables)}\n")
-- MAGIC
-- MAGIC for t in tables:
-- MAGIC     tbl_name = t["tableName"]
-- MAGIC     full_name = f"retail_catalog.retail_control.{tbl_name}"
-- MAGIC     df = spark.table(full_name)
-- MAGIC     cnt = df.count()
-- MAGIC     print("=" * 80)
-- MAGIC     print(f"TABLE: {full_name}  |  ROW COUNT: {cnt}")
-- MAGIC     print("=" * 80)
-- MAGIC     if cnt > 0:
-- MAGIC         display(df)
-- MAGIC     else:
-- MAGIC         print("(Empty table - 0 rows)\n")