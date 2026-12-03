-- 00-create-schema.sql — Synapse warehouse (Project 05)
-- Run this in the DEDICATED SQL pool (retaildw) in Synapse Studio,
-- BEFORE the first load. Creates:
--   stg.*  — staging tables (loaded from the lake by 01-external-tables.sql)
--   dbo.dim_* / dbo.fact_sales — star schema (loaded by usp_load_warehouse)
-- Safe to re-run: every object is created IF NOT EXISTS.
--
-- Synapse dedicated-pool rules baked into this script (see the README for
-- the full list):
--   * MERGE is NOT supported in dedicated SQL pools — the load proc uses
--     UPDATE + INSERT instead.
--   * PRIMARY KEY / UNIQUE / FOREIGN KEY constraints are NOT ENFORCED in
--     dedicated SQL pools. They are declared as documentation for the
--     optimizer and for tools like Power BI, and the load logic (not the
--     engine) guarantees uniqueness — see 02-load-warehouse.sql.
--   * IDENTITY columns generate values per distribution, not one global
--     sequence. Surrogate keys here are therefore deterministic
--     ROW_NUMBER() values computed at load time (stable across runs),
--     not IDENTITY columns.

-- ---------------------------------------------------------------------------
-- Staging: raw but typed. 01-external-tables.sql TRUNCATEs + reloads these
-- on every load, so they always hold the latest lake contents.
-- ROUND_ROBIN + HEAP: the fastest shape for bulk load; no distribution
-- or index to maintain while the data is being written.
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'stg')
    EXEC('CREATE SCHEMA stg');
GO

IF OBJECT_ID('stg.stg_products', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_products (
        product_id   INT           NOT NULL,
        product_name NVARCHAR(100) NOT NULL,
        category     NVARCHAR(50)  NOT NULL,
        unit_price   DECIMAL(10,2) NOT NULL
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END
GO

IF OBJECT_ID('stg.stg_customers', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_customers (
        customer_id  INT           NOT NULL,
        first_name   NVARCHAR(50)  NOT NULL,
        last_name    NVARCHAR(50)  NOT NULL,
        email        NVARCHAR(100) NOT NULL,
        country      NVARCHAR(50)  NOT NULL,
        signup_date  DATE          NULL
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END
GO

IF OBJECT_ID('stg.stg_orders', 'U') IS NULL
BEGIN
    CREATE TABLE stg.stg_orders (
        order_id     INT           NOT NULL,
        customer_id  INT           NOT NULL,
        product_id   INT           NOT NULL,
        order_date   DATE          NOT NULL,
        quantity     INT           NOT NULL,
        unit_price   DECIMAL(10,2) NOT NULL,
        total_amount DECIMAL(12,2) NOT NULL
    )
    WITH (DISTRIBUTION = ROUND_ROBIN, HEAP);
END
GO

-- ---------------------------------------------------------------------------
-- Gold: star schema.
-- Dimensions are SCD Type 1: a changed attribute overwrites the old value.
--   * Dims are REPLICATE — they are small (50 products, 200 customers),
--     so a full copy on every compute node means dimension joins never
--     shuffle data across the network.
--   * CLUSTERED INDEX on the surrogate key: the join key, kept sorted.
--   * Surrogate keys are deterministic: ROW_NUMBER() OVER (ORDER BY
--     business key) at load time, so the same product always gets the
--     same key and re-running the load never renumbers a dimension.
-- ---------------------------------------------------------------------------
IF OBJECT_ID('dbo.dim_product', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_product (
        product_key   INT           NOT NULL,   -- deterministic surrogate key
        product_id    INT           NOT NULL,   -- business key from source
        product_name  NVARCHAR(100) NOT NULL,
        category      NVARCHAR(50)  NOT NULL,
        unit_price    DECIMAL(10,2) NOT NULL,
        effective_from DATE         NOT NULL,
        is_current    BIT           NOT NULL,
        CONSTRAINT PK_dim_product PRIMARY KEY NONCLUSTERED (product_key) NOT ENFORCED,
        CONSTRAINT UQ_dim_product_business_key UNIQUE (product_id) NOT ENFORCED
    )
    WITH (DISTRIBUTION = REPLICATE, CLUSTERED INDEX (product_key));
END
GO

IF OBJECT_ID('dbo.dim_customer', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_customer (
        customer_key  INT           NOT NULL,   -- deterministic surrogate key
        customer_id   INT           NOT NULL,   -- business key from source
        first_name    NVARCHAR(50)  NOT NULL,
        last_name     NVARCHAR(50)  NOT NULL,
        email         NVARCHAR(100) NOT NULL,
        country       NVARCHAR(50)  NOT NULL,
        signup_date   DATE          NULL,
        CONSTRAINT PK_dim_customer PRIMARY KEY NONCLUSTERED (customer_key) NOT ENFORCED,
        CONSTRAINT UQ_dim_customer_business_key UNIQUE (customer_id) NOT ENFORCED
    )
    WITH (DISTRIBUTION = REPLICATE, CLUSTERED INDEX (customer_key));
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
        CONSTRAINT PK_dim_date PRIMARY KEY NONCLUSTERED (date_key) NOT ENFORCED,
        CONSTRAINT UQ_dim_date_full_date UNIQUE (full_date) NOT ENFORCED
    )
    WITH (DISTRIBUTION = REPLICATE, CLUSTERED INDEX (date_key));
END
GO

-- ---------------------------------------------------------------------------
-- Fact: one row per order.
--   * DISTRIBUTION = HASH(product_key): the fact is hash-distributed on
--     the key it joins to most, so fact-to-dim joins stay local to each
--     compute node instead of shuffling. (Pick the hash key from your
--     real query pattern — measure, don't guess.)
--   * CLUSTERED COLUMNSTORE INDEX: the default for analytics — heavy
--     compression and fast aggregations over millions of rows.
--   * No surrogate sales_key: order_id is unique per order, so it IS the
--     fact's business key. Idempotency = anti-join on order_id in the
--     load proc (see 02-load-warehouse.sql).
-- ---------------------------------------------------------------------------
IF OBJECT_ID('dbo.fact_sales', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.fact_sales (
        order_id     INT           NOT NULL,   -- business key from source
        date_key     INT           NOT NULL,
        product_key  INT           NOT NULL,
        customer_key INT           NOT NULL,
        quantity     INT           NOT NULL,
        unit_price   DECIMAL(10,2) NOT NULL,
        total_amount DECIMAL(12,2) NOT NULL,
        load_date    DATE          NOT NULL,
        CONSTRAINT PK_fact_sales PRIMARY KEY NONCLUSTERED (order_id) NOT ENFORCED,
        CONSTRAINT FK_fact_sales_date
            FOREIGN KEY (date_key) REFERENCES dbo.dim_date (date_key) NOT ENFORCED,
        CONSTRAINT FK_fact_sales_product
            FOREIGN KEY (product_key) REFERENCES dbo.dim_product (product_key) NOT ENFORCED,
        CONSTRAINT FK_fact_sales_customer
            FOREIGN KEY (customer_key) REFERENCES dbo.dim_customer (customer_key) NOT ENFORCED
    )
    WITH (DISTRIBUTION = HASH(product_key), CLUSTERED COLUMNSTORE INDEX);
END
GO
