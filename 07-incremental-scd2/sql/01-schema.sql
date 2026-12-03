-- 01-schema.sql — Incremental Loads & SCD Type 2 (Project 07)
-- Run this AFTER 00-control-tables.sql. Creates:
--   stg.*        — staging tables (loaded by the ADF Copy activities).
--                  Each run TRUNCATEs and reloads them with one source
--                  batch. Products/customers files are FULL snapshots;
--                  the orders file is a DELTA (only new orders).
--                  Every row carries updated_at, the column the
--                  watermark is built on.
--   dbo.dim_*    — SCD Type 2 dimensions: one row per VERSION of a
--                  business key. effective_from / effective_to say when
--                  a version was true; is_current marks the live one.
--   dbo.dim_date — date dimension (same shape as Project 01).
--   dbo.fact_sales — fact table; order_id is unique, so re-running a
--                  batch never double-counts.
-- Safe to re-run: every object is created IF NOT EXISTS.

-- ---------------------------------------------------------------------------
-- Staging: raw but typed. updated_at is the watermark column; it must be
-- present in every source file (the generator writes it).
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'stg')
    EXEC('CREATE SCHEMA stg');
GO

IF OBJECT_ID('stg.stg_products', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_products (
        product_id       INT            NOT NULL,
        product_name     NVARCHAR(100)  NOT NULL,
        category         NVARCHAR(50)   NOT NULL,
        unit_price       DECIMAL(10,2)  NOT NULL,
        updated_at       DATETIME2(0)   NOT NULL,   -- source row's last-change time
        source_batch_date DATE          NULL        -- filled by the Copy activity
    );
END
GO

IF OBJECT_ID('stg.stg_customers', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_customers (
        customer_id      INT            NOT NULL,
        first_name       NVARCHAR(50)   NOT NULL,
        last_name        NVARCHAR(50)   NOT NULL,
        email            NVARCHAR(100)  NOT NULL,
        country          NVARCHAR(50)   NOT NULL,
        signup_date      DATE           NULL,
        updated_at       DATETIME2(0)   NOT NULL,
        source_batch_date DATE          NULL
    );
END
GO

IF OBJECT_ID('stg.stg_orders', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_orders (
        order_id         INT            NOT NULL,
        customer_id      INT            NOT NULL,
        product_id       INT            NOT NULL,
        order_date       DATE           NOT NULL,
        quantity         INT            NOT NULL,
        unit_price       DECIMAL(10,2)  NOT NULL,
        total_amount     DECIMAL(12,2)  NOT NULL,
        updated_at       DATETIME2(0)   NOT NULL,
        source_batch_date DATE          NULL
    );
END
GO

-- ---------------------------------------------------------------------------
-- Gold: SCD Type 2 dimensions.
-- A business key (product_id / customer_id) has MANY rows over time, one
-- per version. The current version has is_current = 1 and
-- effective_to = NULL. When a tracked attribute changes, the old row is
-- closed (effective_to = day before the change, is_current = 0) and a new
-- row opens (effective_from = change date, is_current = 1).
-- Tracked attributes — changes to these open a new version:
--   dim_product:  product_name, category, unit_price
--   dim_customer: first_name, last_name, email, country
-- signup_date is NOT tracked: it never changes, so it rides along.
-- ---------------------------------------------------------------------------
IF OBJECT_ID('dbo.dim_product', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_product (
        product_key    INT            IDENTITY(1,1) NOT NULL,
        product_id     INT            NOT NULL,   -- business key from source
        product_name   NVARCHAR(100)  NOT NULL,
        category       NVARCHAR(50)   NOT NULL,
        unit_price     DECIMAL(10,2)  NOT NULL,
        effective_from DATE           NOT NULL,   -- first day this version is true
        effective_to   DATE           NULL,       -- last day true; NULL = still current
        is_current     BIT            NOT NULL DEFAULT 1,
        load_date      DATE           NOT NULL DEFAULT CAST(GETDATE() AS DATE),
        CONSTRAINT PK_dim_product PRIMARY KEY (product_key)
    );
    -- One current row per business key; history rows are unrestricted.
    CREATE UNIQUE INDEX UQ_dim_product_current
        ON dbo.dim_product (product_id) WHERE is_current = 1;
END
GO

IF OBJECT_ID('dbo.dim_customer', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_customer (
        customer_key   INT            IDENTITY(1,1) NOT NULL,
        customer_id    INT            NOT NULL,   -- business key from source
        first_name     NVARCHAR(50)   NOT NULL,
        last_name      NVARCHAR(50)   NOT NULL,
        email          NVARCHAR(100)  NOT NULL,
        country        NVARCHAR(50)   NOT NULL,
        signup_date    DATE           NULL,
        effective_from DATE           NOT NULL,
        effective_to   DATE           NULL,
        is_current     BIT            NOT NULL DEFAULT 1,
        load_date      DATE           NOT NULL DEFAULT CAST(GETDATE() AS DATE),
        CONSTRAINT PK_dim_customer PRIMARY KEY (customer_key)
    );
    CREATE UNIQUE INDEX UQ_dim_customer_current
        ON dbo.dim_customer (customer_id) WHERE is_current = 1;
END
GO

IF OBJECT_ID('dbo.dim_date', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_date (
        date_key    INT  NOT NULL,   -- YYYYMMDD, e.g. 20261202
        full_date   DATE NOT NULL,
        year_num    SMALLINT NOT NULL,
        quarter_num TINYINT NOT NULL,
        month_num   TINYINT NOT NULL,
        month_name  NVARCHAR(20) NOT NULL,
        day_num     TINYINT NOT NULL,
        day_of_week TINYINT NOT NULL,   -- 1 = Sunday .. 7 = Saturday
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
