-- 03-verify.sql — Incremental Loads & SCD Type 2 (Project 07)
-- Run these checks after each batch to prove the load did what the
-- framework promises. Expected results are for the generator defaults
-- (batch 1: 50 products, 200 customers, 5,000 orders;
--  batch 2: 3 changed products, 5 changed customers, 3 new products,
--  5 new customers, 1 deleted product, 1 deleted customer, 500 new
--  orders). If you changed the generator counts, adjust the expectations.

-- --- 1. Where are the watermarks? ---------------------------------------
-- After batch 1: all three = 2026-12-01 08:00:00.
-- After batch 2: all three = 2026-12-03 08:00:00.
SELECT source_name, watermark_value, last_updated
FROM ctl.watermark
ORDER BY source_name;
GO

-- --- 2. What did each run do? -------------------------------------------
-- Batch 1: products rows_new = 50, customers rows_new = 200,
--          orders rows_new = 5000, everything else 0.
-- Batch 2: products rows_new = 6 (3 changed + 3 new), rows_changed = 3,
--          rows_deleted = 1; customers rows_new = 10 (5 changed + 5 new),
--          rows_changed = 5, rows_deleted = 1; orders rows_new = 500.
SELECT batch_date, source_name,
       rows_staged, rows_new, rows_changed, rows_deleted, rows_skipped,
       watermark_before, watermark_after
FROM ctl.load_audit
ORDER BY batch_date, source_name;
GO

-- --- 3. Dimensions: current vs history ----------------------------------
-- After batch 1: 50 current products, 0 history; 200 current customers, 0 history.
-- After batch 2: 52 current products (50 - 1 deleted + 3 new), 4 history rows
-- (3 changed + 1 deleted); 204 current customers (200 - 1 + 5), 6 history rows.
SELECT 'dim_product' AS dim,
       SUM(CASE WHEN is_current = 1 THEN 1 ELSE 0 END) AS current_rows,
       SUM(CASE WHEN is_current = 0 THEN 1 ELSE 0 END) AS history_rows,
       COUNT(*) AS total_rows
FROM dbo.dim_product
UNION ALL
SELECT 'dim_customer',
       SUM(CASE WHEN is_current = 1 THEN 1 ELSE 0 END),
       SUM(CASE WHEN is_current = 0 THEN 1 ELSE 0 END),
       COUNT(*)
FROM dbo.dim_customer;
GO

-- --- 4. History of one changed product -----------------------------------
-- Product 5 changed price in batch 2: two rows, the old one closed the
-- day before batch 2, the new one current from batch 2.
SELECT product_key, product_id, product_name, unit_price,
       effective_from, effective_to, is_current
FROM dbo.dim_product
WHERE product_id = 5
ORDER BY effective_from;
GO

-- --- 5. The deleted rows --------------------------------------------------
-- Product 9 and customer 8 vanished from the batch 2 snapshot: one closed
-- row each, is_current = 0, effective_to = day before batch 2.
SELECT product_key, product_id, product_name,
       effective_from, effective_to, is_current
FROM dbo.dim_product
WHERE product_id = 9;
SELECT customer_key, customer_id, first_name, last_name,
       effective_from, effective_to, is_current
FROM dbo.dim_customer
WHERE customer_id = 8;
GO

-- --- 6. Fact: counts and money -------------------------------------------
-- After batch 1: 5,000 orders. After batch 2: 5,500 orders.
-- Re-running a batch must NOT change these numbers (idempotent fact).
SELECT COUNT(*) AS fact_rows,
       SUM(total_amount) AS total_revenue,
       MIN(load_date) AS first_load,
       MAX(load_date) AS last_load
FROM dbo.fact_sales;
GO

-- --- 7. Point-in-time check ------------------------------------------------
-- Revenue by product version: orders placed before batch 2 join the OLD
-- price version, orders after batch 2 join the NEW one. Product 5's old
-- version should carry revenue, and so should the new version (from the
-- batch 2 orders that bought it).
SELECT dp.product_key, dp.product_id, dp.unit_price AS version_price,
       dp.effective_from, dp.effective_to,
       COUNT(f.order_id) AS orders_on_this_version,
       SUM(f.total_amount) AS revenue_on_this_version
FROM dbo.dim_product dp
LEFT JOIN dbo.fact_sales f ON f.product_key = dp.product_key
WHERE dp.product_id = 5
GROUP BY dp.product_key, dp.product_id, dp.unit_price,
         dp.effective_from, dp.effective_to
ORDER BY dp.effective_from;
GO

-- --- 8. Current-state report (what a BI tool would read) ------------------
SELECT TOP 10
    p.product_name,
    p.category,
    SUM(f.quantity) AS units_sold,
    SUM(f.total_amount) AS revenue
FROM dbo.fact_sales f
JOIN dbo.dim_product p ON p.product_key = f.product_key AND p.is_current = 1
GROUP BY p.product_name, p.category
ORDER BY revenue DESC;
GO
