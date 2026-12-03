-- 00-reporting-views.sql — Capstone reporting views (Project 10)
-- Run this in the DEDICATED SQL pool (retaildw) in Synapse Studio,
-- AFTER the warehouse load (05-synapse-warehouse, usp_load_warehouse)
-- has run at least once. Creates three views in the rpt schema, on top
-- of the star schema (dbo.fact_sales + dbo.dim_*):
--   rpt.vw_sales_daily        — one row per day: revenue, orders, units
--   rpt.vw_sales_by_category  — one row per product category
--   rpt.vw_customer_value     — one row per customer: lifetime value
-- The Power BI report (powerbi/report-spec.md) reads these three views
-- and nothing else, so the report never touches the raw fact table.
-- Safe to re-run: every view is created with CREATE OR ALTER.

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'rpt')
    EXEC('CREATE SCHEMA rpt');
GO

-- ---------------------------------------------------------------------------
-- vw_sales_daily — the time series the Overview page is built on.
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW rpt.vw_sales_daily AS
SELECT
    d.full_date,
    d.year_num,
    d.quarter_num,
    d.month_num,
    d.month_name,
    d.day_name,
    d.is_weekend,
    COUNT(DISTINCT f.order_id) AS order_count,
    SUM(f.quantity)            AS units_sold,
    SUM(f.total_amount)        AS total_revenue,
    -- Average order value for the day. NULLIF guards the (impossible but
    -- cheap to defend) zero-orders day.
    SUM(f.total_amount) / NULLIF(COUNT(DISTINCT f.order_id), 0) AS avg_order_value
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_date AS d
    ON d.date_key = f.date_key
GROUP BY
    d.full_date, d.year_num, d.quarter_num, d.month_num,
    d.month_name, d.day_name, d.is_weekend;
GO

-- ---------------------------------------------------------------------------
-- vw_sales_by_category — the category breakdown page.
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW rpt.vw_sales_by_category AS
SELECT
    p.category,
    COUNT(DISTINCT p.product_id) AS product_count,
    COUNT(DISTINCT f.order_id)   AS order_count,
    SUM(f.quantity)              AS units_sold,
    SUM(f.total_amount)          AS total_revenue,
    SUM(f.total_amount) / NULLIF(COUNT(DISTINCT f.order_id), 0) AS avg_order_value
FROM dbo.fact_sales AS f
INNER JOIN dbo.dim_product AS p
    ON p.product_key = f.product_key
GROUP BY p.category;
GO

-- ---------------------------------------------------------------------------
-- vw_customer_value — one row per customer, for the Customers page.
-- first_order_date / last_order_date come from dim_date so the report can
-- show "days since last order" without touching the fact table again.
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW rpt.vw_customer_value AS
SELECT
    c.customer_key,
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.country,
    c.signup_date,
    COUNT(DISTINCT f.order_id) AS order_count,
    SUM(f.quantity)            AS units_bought,
    SUM(f.total_amount)        AS lifetime_value,
    SUM(f.total_amount) / NULLIF(COUNT(DISTINCT f.order_id), 0) AS avg_order_value,
    MIN(d.full_date)           AS first_order_date,
    MAX(d.full_date)           AS last_order_date
FROM dbo.dim_customer AS c
LEFT JOIN dbo.fact_sales AS f
    ON f.customer_key = c.customer_key
LEFT JOIN dbo.dim_date AS d
    ON d.date_key = f.date_key
GROUP BY
    c.customer_key, c.customer_id, c.first_name, c.last_name,
    c.email, c.country, c.signup_date;
GO
