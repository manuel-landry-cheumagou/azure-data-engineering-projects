-- Warehouse 01 — Load the Gold marts into the Fabric Warehouse
--
-- What it does:
--   Copies the six Gold tables from the lakehouse into this Warehouse
--   with CREATE TABLE AS SELECT (CTAS), so the same marts exist as
--   warehouse tables too.
--
-- Before running: create the Warehouse item in the same workspace as the
-- lakehouse (Step 6 in the README) and run notebooks 01–03 first, so the
-- Gold tables exist. The three-part names below must match your lakehouse
-- name — edit `retail_lakehouse` if you named it differently.
--
-- Fabric Warehouse notes (different from Synapse dedicated pools):
--   - No distribution options, no indexes to choose: the Warehouse
--     manages storage and performance itself.
--   - CTAS is the standard way to load a table from a query.
--   - Cross-item reads use three-part names:
--         <lakehouse-name>.dbo.<table>
--     and only work when the lakehouse is in the same workspace.
--
-- Run order: after notebook 03. Re-running is safe: each CTAS drops
-- the table first, so the Warehouse always ends up matching the
-- lakehouse Gold tables exactly.

-- --- Dimensions ------------------------------------------------------------

DROP TABLE IF EXISTS dbo.gold_dim_product;
CREATE TABLE dbo.gold_dim_product AS
SELECT product_key, product_id, product_name, category, unit_price
FROM retail_lakehouse.dbo.gold_dim_product;

DROP TABLE IF EXISTS dbo.gold_dim_customer;
CREATE TABLE dbo.gold_dim_customer AS
SELECT customer_key, customer_id, first_name, last_name, email, country, signup_date
FROM retail_lakehouse.dbo.gold_dim_customer;

DROP TABLE IF EXISTS dbo.gold_dim_date;
CREATE TABLE dbo.gold_dim_date AS
SELECT date_key, order_date, year, quarter, month, month_name, day, day_of_week
FROM retail_lakehouse.dbo.gold_dim_date;

-- --- Fact ------------------------------------------------------------------

DROP TABLE IF EXISTS dbo.gold_fact_sales;
CREATE TABLE dbo.gold_fact_sales AS
SELECT order_id, product_key, customer_key, date_key, order_date,
       quantity, unit_price, total_amount
FROM retail_lakehouse.dbo.gold_fact_sales;

-- --- Reporting aggregates --------------------------------------------------

DROP TABLE IF EXISTS dbo.gold_monthly_revenue;
CREATE TABLE dbo.gold_monthly_revenue AS
SELECT year_month, revenue, order_count, total_quantity, average_order_value
FROM retail_lakehouse.dbo.gold_monthly_revenue;

DROP TABLE IF EXISTS dbo.gold_top_products;
CREATE TABLE dbo.gold_top_products AS
SELECT product_name, category, revenue, order_count, total_quantity
FROM retail_lakehouse.dbo.gold_top_products;

-- Expected result: six tables created. Check the counts with
-- warehouse/02-verify.sql before building the semantic model on top.
