-- 01-external-tables.sql — Synapse warehouse (Project 05)
-- Run this in the DEDICATED SQL pool (retaildw), AFTER 00-create-schema.sql.
--
-- What it does:
--   1. Creates a database-scoped credential for the workspace's managed
--      identity, plus one external data source per lake container.
--   2. Creates external tables over the Parquet files Projects 01–02
--      wrote to the lake (Bronze products/customers/orders, Silver
--      orders_clean + quarantine).
--   3. Loads the staging tables from those external tables.
--
-- BEFORE YOU RUN THIS:
--   * Replace <storage-account> with your ADLS Gen2 account name
--     (deployment output `storageAccountName`).
--   * Grant the Synapse workspace's managed identity the
--     "Storage Blob Data Reader" role on the storage account — otherwise
--     every query below fails with an authorization error. See README
--     Step 2 for the exact command.
--   * If you have NOT run Project 02, the Silver folders do not exist
--     yet. Use the COPY INTO bootstrap at the bottom of this file
--     instead of the "load staging from the lake" block, and skip the
--     external tables for Silver (Bronze still works once you have
--     uploaded a landing batch).
--
-- Why external tables instead of COPY INTO for the lake path?
-- COPY INTO is a one-off bulk load; an external table is a live window
-- onto the lake — you can SELECT from it, join it to warehouse tables,
-- and re-run the staging load any time without moving files.

-- ---------------------------------------------------------------------------
-- 1. Credential + data sources (managed identity auth — no keys in SQL).
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.database_scoped_credentials WHERE name = 'msi_cred')
BEGIN
    CREATE DATABASE SCOPED CREDENTIAL msi_cred
    WITH IDENTITY = 'Managed Identity';
END
GO

IF NOT EXISTS (SELECT * FROM sys.external_data_sources WHERE name = 'syn_lake_bronze')
BEGIN
    CREATE EXTERNAL DATA SOURCE syn_lake_bronze
    WITH (
        LOCATION = 'abfss://bronze@<storage-account>.dfs.core.windows.net',
        CREDENTIAL = msi_cred,
        TYPE = HADOOP
    );
END
GO

IF NOT EXISTS (SELECT * FROM sys.external_data_sources WHERE name = 'syn_lake_silver')
BEGIN
    CREATE EXTERNAL DATA SOURCE syn_lake_silver
    WITH (
        LOCATION = 'abfss://silver@<storage-account>.dfs.core.windows.net',
        CREDENTIAL = msi_cred,
        TYPE = HADOOP
    );
END
GO

IF NOT EXISTS (SELECT * FROM sys.external_file_formats WHERE name = 'parquet_format')
BEGIN
    CREATE EXTERNAL FILE FORMAT parquet_format
    WITH (FORMAT_TYPE = PARQUET);
END
GO

-- ---------------------------------------------------------------------------
-- 2. External tables over the lake.
-- LOCATION is a folder relative to the data source. The folder is read
-- recursively, so Bronze's _batch_date=... partitions are all included.
-- Only *.parquet files are read: the Delta _delta_log/*.json files and
-- _SUCCESS markers are ignored because the file format is Parquet.
-- Columns listed here are the ones the warehouse needs; extra columns
-- in the files (Bronze audit columns) are simply not read.
-- ---------------------------------------------------------------------------
IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'ext')
    EXEC('CREATE SCHEMA ext');
GO

IF OBJECT_ID('ext.bronze_products', 'U') IS NULL
BEGIN
    CREATE EXTERNAL TABLE ext.bronze_products (
        product_id   INT,
        product_name NVARCHAR(100),
        category     NVARCHAR(50),
        unit_price   DECIMAL(10,2)
    )
    WITH (
        LOCATION = 'products',
        DATA_SOURCE = syn_lake_bronze,
        FILE_FORMAT = parquet_format
    );
END
GO

IF OBJECT_ID('ext.bronze_customers', 'U') IS NULL
BEGIN
    CREATE EXTERNAL TABLE ext.bronze_customers (
        customer_id  INT,
        first_name   NVARCHAR(50),
        last_name    NVARCHAR(50),
        email        NVARCHAR(100),
        country      NVARCHAR(50),
        signup_date  DATE
    )
    WITH (
        LOCATION = 'customers',
        DATA_SOURCE = syn_lake_bronze,
        FILE_FORMAT = parquet_format
    );
END
GO

IF OBJECT_ID('ext.bronze_orders', 'U') IS NULL
BEGIN
    CREATE EXTERNAL TABLE ext.bronze_orders (
        order_id     INT,
        customer_id  INT,
        product_id   INT,
        order_date   DATE,
        quantity     INT,
        unit_price   DECIMAL(10,2),
        total_amount DECIMAL(12,2)
    )
    WITH (
        LOCATION = 'orders',
        DATA_SOURCE = syn_lake_bronze,
        FILE_FORMAT = parquet_format
    );
END
GO

IF OBJECT_ID('ext.silver_orders', 'U') IS NULL
BEGIN
    CREATE EXTERNAL TABLE ext.silver_orders (
        order_id     INT,
        customer_id  INT,
        product_id   INT,
        order_date   DATE,
        quantity     INT,
        unit_price   DECIMAL(10,2),
        total_amount DECIMAL(12,2)
    )
    WITH (
        LOCATION = 'orders_clean',
        DATA_SOURCE = syn_lake_silver,
        FILE_FORMAT = parquet_format
    );
END
GO

IF OBJECT_ID('ext.silver_quarantine', 'U') IS NULL
BEGIN
    CREATE EXTERNAL TABLE ext.silver_quarantine (
        order_id     INT,
        customer_id  INT,
        product_id   INT,
        order_date   DATE,
        quantity     INT,
        unit_price   DECIMAL(10,2),
        total_amount DECIMAL(12,2),
        quarantine_reason NVARCHAR(200)
    )
    WITH (
        LOCATION = 'quarantine_orders',
        DATA_SOURCE = syn_lake_silver,
        FILE_FORMAT = parquet_format
    );
END
GO

-- Quick sanity check: if these return 0 rows, the lake folders are empty
-- (or the managed identity cannot read them) — fix that before loading.
-- SELECT COUNT(*) FROM ext.bronze_products;
-- SELECT COUNT(*) FROM ext.silver_orders;

-- ---------------------------------------------------------------------------
-- 3. Load staging from the lake (the normal path — run this block).
-- Dims come from Bronze (Silver dims live in the Databricks Hive
-- metastore, not in a lake folder, so Bronze is the readable copy);
-- orders come from Silver orders_clean, which is already validated and
-- deduplicated. The load proc re-checks orphans before inserting the
-- fact, so a bad Bronze dim row cannot poison the warehouse.
-- ---------------------------------------------------------------------------
TRUNCATE TABLE stg.stg_products;
TRUNCATE TABLE stg.stg_customers;
TRUNCATE TABLE stg.stg_orders;
GO

INSERT INTO stg.stg_products (product_id, product_name, category, unit_price)
SELECT product_id, product_name, category, unit_price
FROM ext.bronze_products;
GO

INSERT INTO stg.stg_customers (customer_id, first_name, last_name, email, country, signup_date)
SELECT customer_id, first_name, last_name, email, country, signup_date
FROM ext.bronze_customers;
GO

INSERT INTO stg.stg_orders (order_id, customer_id, product_id, order_date, quantity, unit_price, total_amount)
SELECT order_id, customer_id, product_id, order_date, quantity, unit_price, total_amount
FROM ext.silver_orders;
GO

-- ---------------------------------------------------------------------------
-- 4. COPY INTO bootstrap (ALTERNATIVE — only if you have not run
--    Project 02 and the Silver folders do not exist).
--    Run this block INSTEAD of block 3 above. It loads staging straight
--    from the landing CSVs the data generator produces. The '*' wildcard
--    loads every dated batch folder under landing/.
--    (Replace <storage-account> first, and re-run the TRUNCATEs above.)
-- ---------------------------------------------------------------------------
-- COPY INTO stg.stg_products
-- FROM 'https://<storage-account>.dfs.core.windows.net/landing/*/products.csv'
-- WITH (
--     FILE_TYPE = 'CSV',
--     FIRSTROW = 2,
--     FIELDTERMINATOR = ',',
--     FIELDQUOTE = '"',
--     CREDENTIAL = (IDENTITY = 'Managed Identity')
-- );
-- GO
-- COPY INTO stg.stg_customers
-- FROM 'https://<storage-account>.dfs.core.windows.net/landing/*/customers.csv'
-- WITH (
--     FILE_TYPE = 'CSV',
--     FIRSTROW = 2,
--     FIELDTERMINATOR = ',',
--     FIELDQUOTE = '"',
--     CREDENTIAL = (IDENTITY = 'Managed Identity')
-- );
-- GO
-- COPY INTO stg.stg_orders
-- FROM 'https://<storage-account>.dfs.core.windows.net/landing/*/orders.csv'
-- WITH (
--     FILE_TYPE = 'CSV',
--     FIRSTROW = 2,
--     FIELDTERMINATOR = ',',
--     FIELDQUOTE = '"',
--     CREDENTIAL = (IDENTITY = 'Managed Identity')
-- );
-- GO
