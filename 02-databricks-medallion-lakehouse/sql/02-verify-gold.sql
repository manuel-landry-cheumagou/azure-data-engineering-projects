-- 02-verify-gold.sql — checks for the Gold layer.
-- Run in a Databricks SQL notebook (or a %sql cell) after notebook 03
-- (or after notebook 04 for the incremental demo).
-- Expected results are for the default generated data (batch 1):
--   fact_sales 5,000 rows; revenue equals SUM(total_amount) in orders_clean.

-- 1. Row counts --------------------------------------------------------------
SELECT 'gold_dim_product' AS table_name, COUNT(*) AS rows FROM retail_lakehouse.gold_dim_product
UNION ALL
SELECT 'gold_dim_customer', COUNT(*) FROM retail_lakehouse.gold_dim_customer
UNION ALL
SELECT 'gold_dim_date', COUNT(*) FROM retail_lakehouse.gold_dim_date
UNION ALL
SELECT 'fact_sales', COUNT(*) FROM retail_lakehouse.fact_sales
UNION ALL
SELECT 'gold_monthly_revenue', COUNT(*) FROM retail_lakehouse.gold_monthly_revenue
UNION ALL
SELECT 'gold_top_products', COUNT(*) FROM retail_lakehouse.gold_top_products;

-- 2. Reconciliation: fact revenue == Silver revenue --------------------------
-- Both numbers must match exactly. A difference means the fact load
-- skipped rows (or double-counted them).
SELECT
  (SELECT ROUND(SUM(total_amount), 2) FROM retail_lakehouse.orders_clean) AS silver_revenue,
  (SELECT ROUND(SUM(total_amount), 2) FROM retail_lakehouse.fact_sales) AS fact_revenue;

-- 3. Reconciliation: fact row count == Silver row count ---------------------
SELECT
  (SELECT COUNT(*) FROM retail_lakehouse.orders_clean) AS silver_orders,
  (SELECT COUNT(*) FROM retail_lakehouse.fact_sales) AS fact_orders;

-- 4. No duplicate order_ids in the fact (idempotency proof) ------------------
-- Must return 0 rows. Re-run notebook 03, then re-run this: still 0.
SELECT order_id, COUNT(*) AS n
FROM retail_lakehouse.fact_sales
GROUP BY order_id HAVING COUNT(*) > 1;

-- 5. dim_date covers exactly the fact's date range ---------------------------
SELECT
  MIN(date_key) AS first_date,
  MAX(date_key) AS last_date,
  COUNT(*) AS days
FROM retail_lakehouse.gold_dim_date;

SELECT MIN(order_date) AS first_order, MAX(order_date) AS last_order
FROM retail_lakehouse.fact_sales;

-- 6. Sample reporting queries -------------------------------------------------
-- Monthly revenue, all categories.
SELECT year, month, month_name, category, order_count, units_sold, revenue
FROM retail_lakehouse.gold_monthly_revenue
ORDER BY year, month, revenue DESC
LIMIT 10;

-- Top 10 products by revenue.
SELECT product_name, category, order_count, units_sold, revenue
FROM retail_lakehouse.gold_top_products;

-- Revenue by country (joins the fact to the Gold customer dimension).
SELECT c.country, COUNT(*) AS orders, ROUND(SUM(f.total_amount), 2) AS revenue
FROM retail_lakehouse.fact_sales f
JOIN retail_lakehouse.gold_dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.country
ORDER BY revenue DESC;
