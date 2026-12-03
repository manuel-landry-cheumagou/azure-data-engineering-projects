-- 02-load-warehouse.sql — Synapse warehouse (Project 05)
-- Run this in the DEDICATED SQL pool (retaildw), AFTER 00-create-schema.sql
-- and AFTER staging is loaded (01-external-tables.sql).
--
-- Creates dbo.usp_load_warehouse, then runs it once. Re-running the proc
-- is safe: dims are SCD Type 1 (changed rows updated, new rows inserted)
-- and the fact insert is an anti-join on order_id, so already-loaded
-- orders are never inserted twice.
--
-- Why no MERGE? Dedicated SQL pools do not support MERGE. The equivalent
-- is UPDATE (changed rows) + INSERT (new rows), which is what this proc
-- does for each dimension.
--
-- Why no IDENTITY surrogate keys? In a dedicated pool, IDENTITY values
-- are generated per distribution, not as one global sequence. The keys
-- here are deterministic ROW_NUMBER() values over the business key, so
-- the same product always gets the same key and re-running the load
-- never renumbers a dimension. The MAX()+ROW_NUMBER() insert assumes a
-- single loader at a time — true for this project; a production system
-- would serialize loads or use hash-based keys instead.

CREATE OR ALTER PROCEDURE dbo.usp_load_warehouse
AS
BEGIN
    SET NOCOUNT ON;

    -- ------------------------------------------------------------------
    -- 1. Date dimension: backfill every date in the staging range.
    --    The tally CTE generates 0..999 (about 2.7 years); extend it if
    --    your staging range is wider. Day-of-week is computed from a
    --    known anchor (2026-01-04 was a Sunday) instead of relying on
    --    DATEFIRST, which varies by session.
    -- ------------------------------------------------------------------
    DECLARE @min_date DATE, @max_date DATE;
    SELECT @min_date = MIN(order_date), @max_date = MAX(order_date)
    FROM stg.stg_orders;

    IF @min_date IS NOT NULL
    BEGIN
        WITH numbers AS (
            SELECT a.n + b.n * 10 + c.n * 100 AS n
            FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS a(n)
            CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS b(n)
            CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS c(n)
        ),
        dates AS (
            SELECT DATEADD(DAY, n, @min_date) AS full_date
            FROM numbers
            WHERE n <= DATEDIFF(DAY, @min_date, @max_date)
        )
        INSERT INTO dbo.dim_date (
            date_key, full_date, year_num, quarter_num, month_num,
            month_name, day_num, day_of_week, day_name, is_weekend
        )
        SELECT
            YEAR(full_date) * 10000 + MONTH(full_date) * 100 + DAY(full_date),
            full_date,
            YEAR(full_date),
            (MONTH(full_date) - 1) / 3 + 1,
            MONTH(full_date),
            CASE MONTH(full_date)
                WHEN 1 THEN 'January' WHEN 2 THEN 'February' WHEN 3 THEN 'March'
                WHEN 4 THEN 'April' WHEN 5 THEN 'May' WHEN 6 THEN 'June'
                WHEN 7 THEN 'July' WHEN 8 THEN 'August' WHEN 9 THEN 'September'
                WHEN 10 THEN 'October' WHEN 11 THEN 'November' WHEN 12 THEN 'December'
            END,
            DAY(full_date),
            ((DATEDIFF(DAY, '2026-01-04', full_date) % 7) + 7) % 7 + 1,
            CASE ((DATEDIFF(DAY, '2026-01-04', full_date) % 7) + 7) % 7 + 1
                WHEN 1 THEN 'Sunday' WHEN 2 THEN 'Monday' WHEN 3 THEN 'Tuesday'
                WHEN 4 THEN 'Wednesday' WHEN 5 THEN 'Thursday' WHEN 6 THEN 'Friday'
                WHEN 7 THEN 'Saturday'
            END,
            CASE WHEN ((DATEDIFF(DAY, '2026-01-04', full_date) % 7) + 7) % 7 + 1 IN (1, 7)
                 THEN 1 ELSE 0 END
        FROM dates AS d
        WHERE NOT EXISTS (
            SELECT 1 FROM dbo.dim_date AS dd WHERE dd.full_date = d.full_date
        );
    END

    -- ------------------------------------------------------------------
    -- 2. dim_product, SCD Type 1: update changed attributes, insert new.
    -- ------------------------------------------------------------------
    UPDATE dp
    SET dp.product_name = s.product_name,
        dp.category     = s.category,
        dp.unit_price   = s.unit_price
    FROM dbo.dim_product AS dp
    INNER JOIN stg.stg_products AS s
        ON s.product_id = dp.product_id
    WHERE dp.product_name <> s.product_name
       OR dp.category     <> s.category
       OR dp.unit_price   <> s.unit_price;

    DECLARE @max_product_key INT = (SELECT ISNULL(MAX(product_key), 0) FROM dbo.dim_product);

    INSERT INTO dbo.dim_product (
        product_key, product_id, product_name, category,
        unit_price, effective_from, is_current
    )
    SELECT
        @max_product_key + ROW_NUMBER() OVER (ORDER BY s.product_id),
        s.product_id, s.product_name, s.category,
        s.unit_price, CAST(GETDATE() AS DATE), 1
    FROM stg.stg_products AS s
    WHERE NOT EXISTS (
        SELECT 1 FROM dbo.dim_product AS dp WHERE dp.product_id = s.product_id
    );

    -- ------------------------------------------------------------------
    -- 3. dim_customer, SCD Type 1: same pattern.
    -- ------------------------------------------------------------------
    UPDATE dc
    SET dc.first_name  = s.first_name,
        dc.last_name   = s.last_name,
        dc.email       = s.email,
        dc.country     = s.country,
        dc.signup_date = s.signup_date
    FROM dbo.dim_customer AS dc
    INNER JOIN stg.stg_customers AS s
        ON s.customer_id = dc.customer_id
    WHERE dc.first_name  <> s.first_name
       OR dc.last_name   <> s.last_name
       OR dc.email       <> s.email
       OR dc.country     <> s.country
       OR ISNULL(dc.signup_date, '1900-01-01') <> ISNULL(s.signup_date, '1900-01-01');

    DECLARE @max_customer_key INT = (SELECT ISNULL(MAX(customer_key), 0) FROM dbo.dim_customer);

    INSERT INTO dbo.dim_customer (
        customer_key, customer_id, first_name, last_name,
        email, country, signup_date
    )
    SELECT
        @max_customer_key + ROW_NUMBER() OVER (ORDER BY s.customer_id),
        s.customer_id, s.first_name, s.last_name,
        s.email, s.country, s.signup_date
    FROM stg.stg_customers AS s
    WHERE NOT EXISTS (
        SELECT 1 FROM dbo.dim_customer AS dc WHERE dc.customer_id = s.customer_id
    );

    -- ------------------------------------------------------------------
    -- 4. fact_sales: idempotent anti-join insert. Orders whose product
    --    or customer is missing from the dims are skipped (they are
    --    counted below, not silently loaded with a bad key). Run
    --    04-verify.sql after this proc to see the counts.
    -- ------------------------------------------------------------------
    DECLARE @orphan_orders INT = (
        SELECT COUNT(*)
        FROM stg.stg_orders AS s
        WHERE NOT EXISTS (SELECT 1 FROM dbo.dim_product AS dp WHERE dp.product_id = s.product_id)
           OR NOT EXISTS (SELECT 1 FROM dbo.dim_customer AS dc WHERE dc.customer_id = s.customer_id)
    );
    PRINT 'Orphan orders skipped (missing product or customer): ' + CAST(@orphan_orders AS VARCHAR(20));

    INSERT INTO dbo.fact_sales (
        order_id, date_key, product_key, customer_key,
        quantity, unit_price, total_amount, load_date
    )
    SELECT
        s.order_id,
        d.date_key,
        dp.product_key,
        dc.customer_key,
        s.quantity,
        s.unit_price,
        s.total_amount,
        CAST(GETDATE() AS DATE)
    FROM stg.stg_orders AS s
    INNER JOIN dbo.dim_date AS d
        ON d.full_date = s.order_date
    INNER JOIN dbo.dim_product AS dp
        ON dp.product_id = s.product_id
    INNER JOIN dbo.dim_customer AS dc
        ON dc.customer_id = s.customer_id
    WHERE NOT EXISTS (
        SELECT 1 FROM dbo.fact_sales AS f WHERE f.order_id = s.order_id
    );

    PRINT 'Load complete.';
END
GO

-- First run:
EXEC dbo.usp_load_warehouse;
GO
