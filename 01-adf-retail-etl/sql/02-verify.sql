-- 02-verify.sql — Retail Sales ETL (Project 01)
-- Run after a pipeline run to check the load. Expected results with the
-- default generated data (5,000 orders, 50 products, 200 customers):
--   stg_orders = 5,000 | dim_product = 50 | dim_customer = 200
--   fact_sales = 5,000 | fact total = staging total (no rows lost)

-- 1. Row counts per layer.
SELECT 'stg_products'  AS table_name, COUNT(*) AS rows_ FROM stg.stg_products
UNION ALL SELECT 'stg_customers', COUNT(*) FROM stg.stg_customers
UNION ALL SELECT 'stg_orders',    COUNT(*) FROM stg.stg_orders
UNION ALL SELECT 'dim_product',   COUNT(*) FROM dbo.dim_product
UNION ALL SELECT 'dim_customer',  COUNT(*) FROM dbo.dim_customer
UNION ALL SELECT 'dim_date',      COUNT(*) FROM dbo.dim_date
UNION ALL SELECT 'fact_sales',    COUNT(*) FROM dbo.fact_sales;
GO

-- 2. Reconciliation: the fact total must equal the staging total.
--    If these differ, some orders were skipped (missing product/customer).
SELECT
    (SELECT SUM(total_amount) FROM stg.stg_orders) AS staging_total,
    (SELECT SUM(total_amount) FROM dbo.fact_sales) AS fact_total,
    (SELECT COUNT(*) FROM stg.stg_orders)          AS staging_orders,
    (SELECT COUNT(*) FROM dbo.fact_sales)          AS fact_orders;
GO

-- 3. Orders that did NOT make it into the fact (should return 0 rows
--    with generated data). If rows appear, the product or customer is
--    missing from the dimensions.
SELECT s.order_id, s.product_id, s.customer_id
FROM stg.stg_orders s
WHERE NOT EXISTS (
    SELECT 1 FROM dbo.fact_sales f WHERE f.order_id = s.order_id
);
GO

-- 4. Sample: top 10 products by revenue.
SELECT TOP (10)
    p.product_name,
    p.category,
    SUM(f.quantity)     AS units_sold,
    SUM(f.total_amount) AS revenue
FROM dbo.fact_sales f
JOIN dbo.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_name, p.category
ORDER BY revenue DESC;
GO

-- 5. Sample: revenue by month.
SELECT
    d.year_num,
    d.month_num,
    d.month_name,
    SUM(f.total_amount) AS revenue,
    COUNT(*)            AS orders_
FROM dbo.fact_sales f
JOIN dbo.dim_date d ON d.date_key = f.date_key
GROUP BY d.year_num, d.month_num, d.month_name
ORDER BY d.year_num, d.month_num;
GO
