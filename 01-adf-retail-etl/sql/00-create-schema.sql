-- 00-create-schema.sql — Retail Sales ETL (Project 01)
-- Run this in the Azure SQL database (retaildw) BEFORE the first pipeline run.
-- Creates:
--   stg.*  — staging tables (silver layer, loaded by the ADF Copy activities)
--   dbo.dim_* / dbo.fact_sales — star schema (gold layer, loaded by usp_load_gold)
-- Safe to re-run: every object is created IF NOT EXISTS.

-- ---------------------------------------------------------------------------
-- Staging (silver): raw but typed. The Copy activities TRUNCATE + reload
-- these tables on every run, so they always hold the latest file contents.
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'stg')
    EXEC('CREATE SCHEMA stg');
GO

IF OBJECT_ID('stg.stg_products', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_products (
        product_id   INT            NOT NULL,
        product_name NVARCHAR(100)  NOT NULL,
        category     NVARCHAR(50)   NOT NULL,
        unit_price   DECIMAL(10,2)  NOT NULL
    );
END
GO

IF OBJECT_ID('stg.stg_customers', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_customers (
        customer_id  INT            NOT NULL,
        first_name   NVARCHAR(50)   NOT NULL,
        last_name    NVARCHAR(50)   NOT NULL,
        email        NVARCHAR(100)  NOT NULL,
        country      NVARCHAR(50)   NOT NULL,
        signup_date  DATE           NULL
    );
END
GO

IF OBJECT_ID('stg.stg_orders', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_orders (
        order_id     INT            NOT NULL,
        customer_id  INT            NOT NULL,
        product_id   INT            NOT NULL,
        order_date   DATE           NOT NULL,
        quantity     INT            NOT NULL,
        unit_price   DECIMAL(10,2)  NOT NULL,
        total_amount DECIMAL(12,2)  NOT NULL
    );
END
GO

-- ---------------------------------------------------------------------------
-- Gold: star schema.
-- Dimensions are SCD Type 1: a changed attribute overwrites the old value,
-- and product_key / customer_key stay stable (no history kept).
-- ---------------------------------------------------------------------------
IF OBJECT_ID('dbo.dim_product', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_product (
        product_key   INT            IDENTITY(1,1) NOT NULL,
        product_id    INT            NOT NULL,   -- business key from source
        product_name  NVARCHAR(100)  NOT NULL,
        category      NVARCHAR(50)   NOT NULL,
        unit_price    DECIMAL(10,2)  NOT NULL,
        effective_from DATE          NOT NULL DEFAULT CAST(GETDATE() AS DATE),
        is_current    BIT            NOT NULL DEFAULT 1,
        CONSTRAINT PK_dim_product PRIMARY KEY (product_key),
        CONSTRAINT UQ_dim_product_business_key UNIQUE (product_id)
    );
END
GO

IF OBJECT_ID('dbo.dim_customer', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_customer (
        customer_key  INT            IDENTITY(1,1) NOT NULL,
        customer_id   INT            NOT NULL,   -- business key from source
        first_name    NVARCHAR(50)   NOT NULL,
        last_name     NVARCHAR(50)   NOT NULL,
        email         NVARCHAR(100)  NOT NULL,
        country       NVARCHAR(50)   NOT NULL,
        signup_date   DATE           NULL,
        CONSTRAINT PK_dim_customer PRIMARY KEY (customer_key),
        CONSTRAINT UQ_dim_customer_business_key UNIQUE (customer_id)
    );
END
GO

IF OBJECT_ID('dbo.dim_date', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_date (
        date_key    INT  NOT NULL,   -- YYYYMMDD, e.g. 20261202
        full_date   DATE NOT NULL,
        year_num    SMALLINT NOT NULL,
        quarter_num TINYINT  NOT NULL,
        month_num   TINYINT  NOT NULL,
        month_name  NVARCHAR(20) NOT NULL,
        day_num     TINYINT  NOT NULL,
        day_of_week TINYINT  NOT NULL,   -- 1 = Sunday .. 7 = Saturday
        day_name    NVARCHAR(20) NOT NULL,
        is_weekend  BIT NOT NULL,
        CONSTRAINT PK_dim_date PRIMARY KEY (date_key),
        CONSTRAINT UQ_dim_date_full_date UNIQUE (full_date)
    );
END
GO

IF OBJECT_ID('dbo.fact_sales', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.fact_sales (
        sales_key    INT            IDENTITY(1,1) NOT NULL,
        order_id     INT            NOT NULL,   -- business key from source
        date_key     INT            NOT NULL,
        product_key  INT            NOT NULL,
        customer_key INT            NOT NULL,
        quantity     INT            NOT NULL,
        unit_price   DECIMAL(10,2)  NOT NULL,
        total_amount DECIMAL(12,2)  NOT NULL,
        load_date    DATE           NOT NULL,
        CONSTRAINT PK_fact_sales PRIMARY KEY (sales_key),
        CONSTRAINT UQ_fact_sales_order UNIQUE (order_id),
        CONSTRAINT FK_fact_sales_date
            FOREIGN KEY (date_key) REFERENCES dbo.dim_date (date_key),
        CONSTRAINT FK_fact_sales_product
            FOREIGN KEY (product_key) REFERENCES dbo.dim_product (product_key),
        CONSTRAINT FK_fact_sales_customer
            FOREIGN KEY (customer_key) REFERENCES dbo.dim_customer (customer_key)
    );
    CREATE INDEX IX_fact_sales_date_key ON dbo.fact_sales (date_key);
    CREATE INDEX IX_fact_sales_product_key ON dbo.fact_sales (product_key);
END
GO
