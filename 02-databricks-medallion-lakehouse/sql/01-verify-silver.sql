-- 01-verify-silver.sql — checks for the Silver layer.
-- Run in a Databricks SQL notebook (or a %sql cell) after notebook 02.
-- Expected results are for the default generated data:
--   batch 1: 50 products, 200 customers, 5,000 clean orders,
--   0 quarantined rows (the generator only makes valid data).

-- 1. Row counts -------------------------------------------------------------
SELECT 'dim_product' AS table_name, COUNT(*) AS rows FROM retail_lakehouse.dim_product
UNION ALL
SELECT 'dim_customer', COUNT(*) FROM retail_lakehouse.dim_customer
UNION ALL
SELECT 'orders_clean', COUNT(*) FROM retail_lakehouse.orders_clean
UNION ALL
SELECT 'quarantine_orders', COUNT(*) FROM retail_lakehouse.quarantine_orders;

-- 2. No duplicate business keys --------------------------------------------
-- Both should return 0 rows.
SELECT product_id, COUNT(*) AS n
FROM retail_lakehouse.dim_product
GROUP BY product_id HAVING COUNT(*) > 1;

SELECT customer_id, COUNT(*) AS n
FROM retail_lakehouse.dim_customer
GROUP BY customer_id HAVING COUNT(*) > 1;

SELECT order_id, COUNT(*) AS n
FROM retail_lakehouse.orders_clean
GROUP BY order_id HAVING COUNT(*) > 1;

-- 3. No invalid values survived cleaning ------------------------------------
-- All three should be 0.
SELECT COUNT(*) AS products_with_bad_price
FROM retail_lakehouse.dim_product
WHERE unit_price IS NULL OR unit_price <= 0;

SELECT COUNT(*) AS customers_with_bad_email
FROM retail_lakehouse.dim_customer
WHERE email IS NULL OR email NOT RLIKE '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$';

SELECT COUNT(*) AS orders_with_bad_amounts
FROM retail_lakehouse.orders_clean
WHERE quantity <= 0 OR total_amount <= 0
   OR ABS(total_amount - quantity * unit_price) > 0.01;

-- 4. No orphans: every clean order references a known product & customer ---
SELECT COUNT(*) AS orders_with_unknown_product
FROM retail_lakehouse.orders_clean o
LEFT ANTI JOIN retail_lakehouse.dim_product p ON o.product_id = p.product_id;

SELECT COUNT(*) AS orders_with_unknown_customer
FROM retail_lakehouse.orders_clean o
LEFT ANTI JOIN retail_lakehouse.dim_customer c ON o.customer_id = c.customer_id;

-- 5. What was quarantined, and why ------------------------------------------
SELECT _quarantine_reason, COUNT(*) AS rows
FROM retail_lakehouse.quarantine_orders
GROUP BY _quarantine_reason;
