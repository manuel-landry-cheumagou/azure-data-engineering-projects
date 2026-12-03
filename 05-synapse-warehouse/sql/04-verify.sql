-- 04-verify.sql — Synapse warehouse (Project 05)
-- Run this in the DEDICATED SQL pool (retaildw) after usp_load_warehouse.
-- Every query prints a check you can read at a glance. Expected results
-- below assume the default generator run (50 products, 200 customers,
-- 5,000 orders, one batch). If you loaded a second batch, the orders
-- count grows but the product/customer counts stay the same.
--
-- The last block is for the SERVERLESS pool — run it there after
-- 03-serverless-views.sql, and compare the lake numbers with the
-- warehouse numbers here. They must agree.

-- 1. Row counts per table -----------------------------------------------
SELECT 'dim_product'  AS [table], COUNT(*) AS rows FROM dbo.dim_product
UNION ALL
SELECT 'dim_customer', COUNT(*) FROM dbo.dim_customer
UNION ALL
SELECT 'dim_date',     COUNT(*) FROM dbo.dim_date
UNION ALL
SELECT 'fact_sales',   COUNT(*) FROM dbo.fact_sales
UNION ALL
SELECT 'stg_orders',   COUNT(*) FROM stg.stg_orders;
-- Expected: dim_product 50, dim_customer 200, dim_date = number of days
-- in the order window (91 for the default 90-day window — start and end
-- dates both included), fact_sales 5000, stg_orders 5000.

-- 2. Staging vs fact reconciliation ---------------------------------------
-- Every staged order should be in the fact (unless it was an orphan —
-- see the PRINT output of the load proc).
SELECT COUNT(*) AS orders_in_staging_but_not_in_fact
FROM stg.stg_orders AS s
WHERE NOT EXISTS (SELECT 1 FROM dbo.fact_sales AS f WHERE f.order_id = s.order_id);
-- Expected: 0.

SELECT COUNT(*) AS orders_in_fact_but_not_in_staging
FROM dbo.fact_sales AS f
WHERE NOT EXISTS (SELECT 1 FROM stg.stg_orders AS s WHERE s.order_id = f.order_id);
-- Expected: 0 on the first load. After a second batch, this counts the
-- orders from batch 1 — that is correct, the fact is cumulative.

-- 3. Revenue reconciliation ----------------------------------------------
SELECT SUM(total_amount) AS staging_revenue FROM stg.stg_orders
UNION ALL
SELECT SUM(total_amount) FROM dbo.fact_sales;
-- Expected: the two numbers are equal on the first load. (The generator
-- is seeded, so the exact value is stable for a given seed — with the
-- defaults (seed 42, 5,000 orders) it is $1,059,860.66. Recompute from
-- the CSVs if you change the seed or the order count: sum the
-- total_amount column.)

-- 4. Lake vs warehouse ----------------------------------------------------
-- The Silver external table and the fact must hold the same orders.
SELECT COUNT(*) AS lake_silver_orders FROM ext.silver_orders;
SELECT COUNT(*) AS warehouse_fact_orders FROM dbo.fact_sales;
-- Expected: equal after the first load. (Bronze may hold MORE rows than
-- Silver: Bronze keeps duplicates and invalid rows that Silver
-- quarantined — check the difference with the next query.)
SELECT COUNT(*) AS quarantined_orders FROM ext.silver_quarantine;
-- Expected: 0 with clean generator data. Anything above 0 means the
-- generator produced rows Silver rejected — read the reasons in
-- ext.silver_quarantine.quarantine_reason.

-- 5. Top products ----------------------------------------------------------
SELECT TOP (10)
    dp.product_name,
    dp.category,
    COUNT(*) AS orders,
    SUM(f.total_amount) AS revenue
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_product AS dp ON dp.product_key = f.product_key
GROUP BY dp.product_name, dp.category
ORDER BY revenue DESC;
-- Expected: 10 rows, revenue descending, no NULL product names.

-- 6. Monthly revenue -------------------------------------------------------
SELECT
    d.year_num,
    d.month_num,
    COUNT(*) AS orders,
    SUM(f.total_amount) AS revenue
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_date AS d ON d.date_key = f.date_key
GROUP BY d.year_num, d.month_num
ORDER BY d.year_num, d.month_num;
-- Expected: one row per month in the order window (default 3 months),
-- revenue > 0 on every row.

-- 7. Date dimension sanity -------------------------------------------------
SELECT MIN(full_date) AS first_date, MAX(full_date) AS last_date,
       COUNT(*) AS days
FROM dbo.dim_date;
-- Expected: first_date = earliest order_date in staging, last_date =
-- latest order_date, days = last - first + 1 (no gaps).

SELECT COUNT(*) AS weekend_days_flagged_wrong
FROM dbo.dim_date
WHERE (day_of_week IN (1, 7) AND is_weekend = 0)
   OR (day_of_week NOT IN (1, 7) AND is_weekend = 1);
-- Expected: 0.

-- ===========================================================================
-- SERVERLESS pool — run this block in the Built-in serverless pool after
-- 03-serverless-views.sql. These numbers must match the warehouse
-- numbers above.
-- ===========================================================================
-- SELECT COUNT(*) AS lake_silver_orders FROM lake.vw_silver_orders_clean;
-- SELECT SUM(total_amount) AS lake_revenue FROM lake.vw_silver_orders_clean;
-- SELECT TOP (5) product_name, total_revenue
-- FROM lake.vw_reporting_sales
-- ORDER BY total_revenue DESC;
