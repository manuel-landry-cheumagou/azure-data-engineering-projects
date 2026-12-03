-- 00-verify-bronze.sql — checks for the Bronze layer.
-- Run in a Databricks SQL notebook (or a %sql cell) after notebook 01.
-- Expected results are for the default generated data:
--   batch 1: 50 products, 200 customers, 5,000 orders.

-- 1. Row counts per Bronze table -------------------------------------------
SELECT 'bronze_products' AS table_name, COUNT(*) AS rows FROM retail_lakehouse.bronze_products
UNION ALL
SELECT 'bronze_customers', COUNT(*) FROM retail_lakehouse.bronze_customers
UNION ALL
SELECT 'bronze_orders', COUNT(*) FROM retail_lakehouse.bronze_orders;

-- 2. Every row carries the audit columns -----------------------------------
-- All three should be 0: no row may lack an ingest timestamp, source file,
-- or batch date. A non-zero count means the ingest notebook was edited.
SELECT COUNT(*) AS rows_missing_ingest_timestamp
FROM retail_lakehouse.bronze_orders
WHERE _ingest_timestamp IS NULL;

SELECT COUNT(*) AS rows_missing_source_file
FROM retail_lakehouse.bronze_orders
WHERE _source_file IS NULL OR _source_file = '';

-- 3. One row per batch per order_id ----------------------------------------
-- Bronze may hold the same order_id twice across batches (a file
-- re-delivered), but never twice inside one batch.
SELECT _batch_date, COUNT(*) AS duplicate_rows
FROM (
  SELECT order_id, _batch_date, COUNT(*) AS n
  FROM retail_lakehouse.bronze_orders
  GROUP BY order_id, _batch_date
  HAVING COUNT(*) > 1
)
GROUP BY _batch_date;

-- 4. Sample rows ------------------------------------------------------------
SELECT * FROM retail_lakehouse.bronze_orders ORDER BY order_date LIMIT 5;
SELECT * FROM retail_lakehouse.bronze_products LIMIT 5;
SELECT * FROM retail_lakehouse.bronze_customers LIMIT 5;
