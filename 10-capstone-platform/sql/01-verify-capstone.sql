-- 01-verify-capstone.sql — End-to-end verification (Project 10)
-- Run this in the DEDICATED SQL pool (retaildw) AFTER the master pipeline
-- (orchestration/pl_capstone_daily.json) has run once. Each block prints
-- one check with an EXPECTED result for the default demo data
-- (batch 1: 50 products, 200 customers, 5,000 orders). If a number is
-- off, the step to re-check is named in the comment above the block.

-- ---------------------------------------------------------------------------
-- 1. The reporting views exist and return rows.
--    EXPECTED: 3 rows, one per view, each with row_count > 0.
--    If a view is empty, the warehouse load (Step 5) did not run.
-- ---------------------------------------------------------------------------
SELECT 'vw_sales_daily'       AS view_name, COUNT(*) AS row_count FROM rpt.vw_sales_daily
UNION ALL
SELECT 'vw_sales_by_category', COUNT(*) FROM rpt.vw_sales_by_category
UNION ALL
SELECT 'vw_customer_value',    COUNT(*) FROM rpt.vw_customer_value;
GO

-- ---------------------------------------------------------------------------
-- 2. Daily revenue reconciles with the fact table.
--    EXPECTED: diff = 0. If it is not, a view is stale — re-run
--    00-reporting-views.sql (views are not materialized, so this should
--    never happen; a non-zero diff means the fact table changed mid-run).
-- ---------------------------------------------------------------------------
SELECT
    (SELECT SUM(total_revenue) FROM rpt.vw_sales_daily) AS view_revenue,
    (SELECT SUM(total_amount)   FROM dbo.fact_sales)     AS fact_revenue,
    (SELECT SUM(total_revenue) FROM rpt.vw_sales_daily)
      - (SELECT SUM(total_amount) FROM dbo.fact_sales)    AS diff;
GO

-- ---------------------------------------------------------------------------
-- 3. Category revenue reconciles with the fact table.
--    EXPECTED: diff = 0.
-- ---------------------------------------------------------------------------
SELECT
    (SELECT SUM(total_revenue) FROM rpt.vw_sales_by_category) AS view_revenue,
    (SELECT SUM(total_amount)   FROM dbo.fact_sales)           AS fact_revenue,
    (SELECT SUM(total_revenue) FROM rpt.vw_sales_by_category)
      - (SELECT SUM(total_amount) FROM dbo.fact_sales)          AS diff;
GO

-- ---------------------------------------------------------------------------
-- 4. Customer lifetime value reconciles with the fact table.
--    EXPECTED: diff = 0. (Customers with no orders contribute NULL, not 0,
--    so the check uses SUM over lifetime_value, which skips NULLs.)
-- ---------------------------------------------------------------------------
SELECT
    (SELECT SUM(lifetime_value) FROM rpt.vw_customer_value) AS view_revenue,
    (SELECT SUM(total_amount)   FROM dbo.fact_sales)         AS fact_revenue,
    (SELECT SUM(lifetime_value) FROM rpt.vw_customer_value)
      - (SELECT SUM(total_amount) FROM dbo.fact_sales)        AS diff;
GO

-- ---------------------------------------------------------------------------
-- 5. Top products by revenue — the number the report's headline visual
--    shows. EXPECTED: 5 rows, all with total_revenue > 0.
--    If this is empty, check the warehouse load, not the views.
-- ---------------------------------------------------------------------------
SELECT TOP (5)
    p.product_name,
    p.category,
    SUM(f.total_amount) AS total_revenue,
    COUNT(DISTINCT f.order_id) AS order_count
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_product AS p
    ON p.product_key = f.product_key
GROUP BY p.product_name, p.category
ORDER BY total_revenue DESC;
GO

-- ---------------------------------------------------------------------------
-- 6. Monthly revenue — the trend the Overview page charts.
--    EXPECTED: one row per month in the demo data (about 3 months for the
--    default 90-day batch), revenue > 0 on every row.
-- ---------------------------------------------------------------------------
SELECT
    d.year_num,
    d.month_num,
    d.month_name,
    SUM(f.total_amount) AS total_revenue,
    COUNT(DISTINCT f.order_id) AS order_count
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_date AS d
    ON d.date_key = f.date_key
GROUP BY d.year_num, d.month_num, d.month_name
ORDER BY d.year_num, d.month_num;
GO

-- ---------------------------------------------------------------------------
-- 7. Date coverage — the fact table should span the whole demo window.
--    EXPECTED: about 91 days for the default 90-day batch (Project 02's
--    generator, --days 90). A much shorter span means the load only picked
--    up part of the landing data — re-check Project 01's bronze copy.
-- ---------------------------------------------------------------------------
SELECT
    MIN(d.full_date) AS first_order_date,
    MAX(d.full_date) AS last_order_date,
    COUNT(DISTINCT d.full_date) AS days_with_orders,
    COUNT(*) AS fact_rows
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_date AS d
    ON d.date_key = f.date_key;
GO
