-- Warehouse 02 — Verify: lakehouse Gold tables vs Warehouse tables
--
-- Run after 01-load-warehouse.sql. Every pair of numbers must match
-- exactly. A mismatch means the Warehouse load ran before the Gold
-- tables were finished (re-run notebook 03, then 01-load-warehouse.sql).

-- Row counts: lakehouse vs warehouse
SELECT 'fact_sales' AS table_name,
       (SELECT COUNT(*) FROM retail_lakehouse.dbo.gold_fact_sales) AS lakehouse_rows,
       (SELECT COUNT(*) FROM dbo.gold_fact_sales) AS warehouse_rows
UNION ALL
SELECT 'dim_product',
       (SELECT COUNT(*) FROM retail_lakehouse.dbo.gold_dim_product),
       (SELECT COUNT(*) FROM dbo.gold_dim_product)
UNION ALL
SELECT 'dim_customer',
       (SELECT COUNT(*) FROM retail_lakehouse.dbo.gold_dim_customer),
       (SELECT COUNT(*) FROM dbo.gold_dim_customer)
UNION ALL
SELECT 'dim_date',
       (SELECT COUNT(*) FROM retail_lakehouse.dbo.gold_dim_date),
       (SELECT COUNT(*) FROM dbo.gold_dim_date);

-- Revenue reconciliation: Warehouse fact vs lakehouse fact vs Silver orders
SELECT SUM(total_amount) AS warehouse_fact_revenue FROM dbo.gold_fact_sales;
SELECT SUM(total_amount) AS lakehouse_fact_revenue
FROM retail_lakehouse.dbo.gold_fact_sales;
SELECT SUM(total_amount) AS silver_orders_revenue
FROM retail_lakehouse.dbo.silver_orders_clean;
-- All three numbers must be identical.

-- Sample report queries (the same numbers the report's KPI cards show)
SELECT TOP 10 product_name, category, revenue, order_count
FROM dbo.gold_top_products
ORDER BY revenue DESC;

SELECT year_month, revenue, order_count, average_order_value
FROM dbo.gold_monthly_revenue
ORDER BY year_month;
