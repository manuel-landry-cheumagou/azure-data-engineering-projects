-- 03-serverless-views.sql — Synapse warehouse (Project 05)
-- Run this in the BUILT-IN SERVERLESS SQL pool (not the dedicated pool).
-- Serverless SQL has no storage of its own: it queries the lake directly
-- with OPENROWSET, so these views cost nothing when nobody queries them
-- (pay per TB scanned, with the first 10 TB/month free on most offers —
-- this demo scans megabytes).
--
-- BEFORE YOU RUN THIS:
--   * Replace <storage-account> with your ADLS Gen2 account name.
--   * Serverless reads the lake as YOUR Azure AD identity (passthrough),
--     so grant YOURSELF the "Storage Blob Data Reader" role on the
--     storage account. See README Step 2.
--   * The 'orders/**/*.parquet' pattern is recursive: Bronze is
--     partitioned into _batch_date=... folders, and ** matches them all.
--
-- What the views give you:
--   lake.vw_bronze_orders_raw   — orders exactly as they landed.
--   lake.vw_silver_orders_clean — validated, deduplicated orders.
--   lake.vw_silver_dim_product / lake.vw_silver_dim_customer
--                               — dimensions read from Bronze (same
--                                 reason as 01: Silver dims live in the
--                                 Databricks Hive metastore, not in a
--                                 lake folder).
--   lake.vw_reporting_sales     — the reporting join, lake-side.
--
-- NOTE — why the reporting view joins lake dims, not warehouse dims:
-- a serverless pool cannot query dedicated-pool tables. The view that
-- joins the WAREHOUSE dims to the lake is dbo.vw_reporting_sales_lake
-- at the bottom of this file — run that block in the DEDICATED pool,
-- where the external tables from 01 already exist.

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'lake')
    EXEC('CREATE SCHEMA lake');
GO

IF NOT EXISTS (SELECT * FROM sys.external_data_sources WHERE name = 'syn_lake_bronze_srv')
BEGIN
    CREATE EXTERNAL DATA SOURCE syn_lake_bronze_srv
    WITH (LOCATION = 'abfss://bronze@<storage-account>.dfs.core.windows.net');
END
GO

IF NOT EXISTS (SELECT * FROM sys.external_data_sources WHERE name = 'syn_lake_silver_srv')
BEGIN
    CREATE EXTERNAL DATA SOURCE syn_lake_silver_srv
    WITH (LOCATION = 'abfss://silver@<storage-account>.dfs.core.windows.net');
END
GO

-- ---------------------------------------------------------------------------
-- Raw Bronze orders, exactly as landed (audit columns included so you can
-- see the batch each row came from).
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW lake.vw_bronze_orders_raw AS
SELECT
    order_id,
    customer_id,
    product_id,
    order_date,
    quantity,
    unit_price,
    total_amount,
    _ingest_timestamp,
    _source_file,
    _batch_date
FROM OPENROWSET(
    BULK 'orders/**/*.parquet',
    DATA_SOURCE = 'syn_lake_bronze_srv',
    FORMAT = 'PARQUET'
) WITH (
    order_id          INT,
    customer_id       INT,
    product_id        INT,
    order_date        DATE,
    quantity          INT,
    unit_price        DECIMAL(10,2),
    total_amount      DECIMAL(12,2),
    _ingest_timestamp DATETIME2,
    _source_file      VARCHAR(500),
    _batch_date       DATE
) AS [o];
GO

-- ---------------------------------------------------------------------------
-- Cleaned Silver orders (validated + deduplicated by Project 02).
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW lake.vw_silver_orders_clean AS
SELECT
    order_id,
    customer_id,
    product_id,
    order_date,
    quantity,
    unit_price,
    total_amount
FROM OPENROWSET(
    BULK 'orders_clean/*.parquet',
    DATA_SOURCE = 'syn_lake_silver_srv',
    FORMAT = 'PARQUET'
) WITH (
    order_id     INT,
    customer_id  INT,
    product_id   INT,
    order_date   DATE,
    quantity     INT,
    unit_price   DECIMAL(10,2),
    total_amount DECIMAL(12,2)
) AS [o];
GO

-- ---------------------------------------------------------------------------
-- Dimensions, read from Bronze (see the header note).
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW lake.vw_silver_dim_product AS
SELECT
    product_id,
    product_name,
    category,
    unit_price
FROM OPENROWSET(
    BULK 'products/**/*.parquet',
    DATA_SOURCE = 'syn_lake_bronze_srv',
    FORMAT = 'PARQUET'
) WITH (
    product_id   INT,
    product_name VARCHAR(100),
    category     VARCHAR(50),
    unit_price   DECIMAL(10,2)
) AS [p];
GO

CREATE OR ALTER VIEW lake.vw_silver_dim_customer AS
SELECT
    customer_id,
    first_name,
    last_name,
    email,
    country,
    signup_date
FROM OPENROWSET(
    BULK 'customers/**/*.parquet',
    DATA_SOURCE = 'syn_lake_bronze_srv',
    FORMAT = 'PARQUET'
) WITH (
    customer_id INT,
    first_name  VARCHAR(50),
    last_name   VARCHAR(50),
    email       VARCHAR(100),
    country     VARCHAR(50),
    signup_date DATE
) AS [c];
GO

-- ---------------------------------------------------------------------------
-- Reporting view, lake-side: revenue by product and month, straight from
-- the lake — no warehouse needed. Compare its numbers with the dedicated
-- pool's fact_sales in 04-verify.sql; they must agree.
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW lake.vw_reporting_sales AS
SELECT
    p.product_name,
    p.category,
    YEAR(o.order_date) AS year_num,
    MONTH(o.order_date) AS month_num,
    COUNT(*) AS order_count,
    SUM(o.quantity) AS total_quantity,
    SUM(o.total_amount) AS total_revenue
FROM lake.vw_silver_orders_clean AS o
INNER JOIN lake.vw_silver_dim_product AS p
    ON p.product_id = o.product_id
GROUP BY p.product_name, p.category, YEAR(o.order_date), MONTH(o.order_date);
GO

-- ===========================================================================
-- RUN THIS BLOCK IN THE DEDICATED POOL (retaildw), NOT in serverless.
-- It joins the WAREHOUSE dimensions to the LAKE through the external
-- tables from 01 — the hybrid pattern: curated dims in the warehouse,
-- raw detail still in the lake, one query across both.
-- ===========================================================================
-- CREATE OR ALTER VIEW dbo.vw_reporting_sales_lake AS
-- SELECT
--     dp.product_name,
--     dp.category,
--     d.year_num,
--     d.month_num,
--     COUNT(*) AS order_count,
--     SUM(o.quantity) AS total_quantity,
--     SUM(o.total_amount) AS total_revenue
-- FROM ext.silver_orders AS o
-- INNER JOIN dbo.dim_product AS dp
--     ON dp.product_id = o.product_id
-- INNER JOIN dbo.dim_date AS d
--     ON d.full_date = o.order_date
-- GROUP BY dp.product_name, dp.category, d.year_num, d.month_num;
-- GO
