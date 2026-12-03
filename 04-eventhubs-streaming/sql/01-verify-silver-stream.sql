-- 01-verify-silver-stream.sql — Silver stream checks (Project 04)
--
-- Run these against the retail_streaming database while notebook 02
-- is running, or after stopping it. Silver lags Bronze by one
-- micro-batch (the trigger interval, default 30 seconds).

-- 1. Clean rows vs Bronze rows. Expected: clean == bronze once the
--    stream has caught up (the producer only makes valid orders).
--    A gap that keeps growing means notebook 02 is stuck — check its
--    Streaming tab.
SELECT
  (SELECT COUNT(*) FROM retail_streaming.bronze_orders_stream) AS bronze_rows,
  (SELECT COUNT(*) FROM retail_streaming.orders_clean_stream) AS clean_rows;

-- 2. Dedupe check: one row per order_id in Silver. Expected: 0
--    duplicates. (dropDuplicates in notebook 02 removes replays.)
SELECT COUNT(*) AS duplicate_order_ids
FROM (
  SELECT order_id, COUNT(*) AS n
  FROM retail_streaming.orders_clean_stream
  GROUP BY order_id
  HAVING COUNT(*) > 1
);

-- 3. Quarantine count and reasons. Expected: 0 rows with the default
--    producer data. Any row here is a bad event — read its reason.
SELECT quarantine_reason, COUNT(*) AS rows
FROM retail_streaming.quarantine_orders_stream
GROUP BY quarantine_reason;

-- 4. Totals still reconcile in Silver. Expected: 0 rows — every clean
--    order's total_amount equals quantity * unit_price (within 1 cent).
SELECT COUNT(*) AS mismatched_totals
FROM retail_streaming.orders_clean_stream
WHERE ABS(total_amount - quantity * unit_price) > 0.01;

-- 5. No orphan orders in Silver. Expected: 0 rows — every clean
--    order's product and customer exist in the dimensions.
SELECT COUNT(*) AS orphan_orders
FROM retail_streaming.orders_clean_stream o
LEFT JOIN retail_streaming.dim_product p ON o.product_id = p.product_id
LEFT JOIN retail_streaming.dim_customer c ON o.customer_id = c.customer_id
WHERE p.product_id IS NULL OR c.customer_id IS NULL;

-- 6. Dimension sizes. Expected: 50 products, 200 customers (the
--    reference data from producer/produce_events.py --reference-dir).
SELECT
  (SELECT COUNT(*) FROM retail_streaming.dim_product) AS products,
  (SELECT COUNT(*) FROM retail_streaming.dim_customer) AS customers;
