-- 01-load-gold.sql — Retail Sales ETL (Project 01)
-- Creates dbo.usp_load_gold, the stored procedure the ADF pipeline calls
-- after the staging tables are loaded. One call does the whole gold load:
--   1. Backfill dim_date for every order date in staging.
--   2. MERGE dim_product and dim_customer (SCD Type 1).
--   3. INSERT new fact rows (idempotent: order_ids already in the fact
--      are skipped, so re-running the pipeline never double-counts).
-- Run this once to create the procedure; the pipeline executes it daily.

CREATE OR ALTER PROCEDURE dbo.usp_load_gold
    @LoadDate DATE = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET @LoadDate = COALESCE(@LoadDate, CAST(GETDATE() AS DATE));

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 1. dim_date: one row per order date present in staging.
        --    A recursive CTE generates the date range; the INSERT ignores
        --    dates that already exist.
        DECLARE @MinDate DATE, @MaxDate DATE;
        SELECT @MinDate = MIN(order_date), @MaxDate = MAX(order_date)
        FROM stg.stg_orders;

        IF @MinDate IS NOT NULL
        BEGIN
            ;WITH Dates AS (
                SELECT @MinDate AS d
                UNION ALL
                SELECT DATEADD(DAY, 1, d) FROM Dates WHERE d < @MaxDate
            )
            INSERT INTO dbo.dim_date
                (date_key, full_date, year_num, quarter_num, month_num,
                 month_name, day_num, day_of_week, day_name, is_weekend)
            SELECT
                CAST(FORMAT(d, 'yyyyMMdd') AS INT),
                d,
                YEAR(d),
                DATEPART(QUARTER, d),
                MONTH(d),
                DATENAME(MONTH, d),
                DAY(d),
                DATEPART(WEEKDAY, d),
                DATENAME(WEEKDAY, d),
                CASE WHEN DATEPART(WEEKDAY, d) IN (1, 7) THEN 1 ELSE 0 END
            FROM Dates
            WHERE NOT EXISTS (
                SELECT 1 FROM dbo.dim_date dd WHERE dd.full_date = Dates.d
            )
            OPTION (MAXRECURSION 0);
        END

        -- 2a. dim_product: SCD Type 1 MERGE on the business key.
        MERGE dbo.dim_product AS target
        USING stg.stg_products AS source
            ON target.product_id = source.product_id
        WHEN MATCHED AND (
                target.product_name <> source.product_name
                OR target.category <> source.category
                OR target.unit_price <> source.unit_price
            ) THEN
            UPDATE SET
                product_name   = source.product_name,
                category       = source.category,
                unit_price     = source.unit_price,
                effective_from = @LoadDate
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (product_id, product_name, category, unit_price, effective_from, is_current)
            VALUES (source.product_id, source.product_name, source.category,
                    source.unit_price, @LoadDate, 1);

        -- 2b. dim_customer: SCD Type 1 MERGE on the business key.
        MERGE dbo.dim_customer AS target
        USING stg.stg_customers AS source
            ON target.customer_id = source.customer_id
        WHEN MATCHED AND (
                target.first_name <> source.first_name
                OR target.last_name <> source.last_name
                OR target.email <> source.email
                OR target.country <> source.country
            ) THEN
            UPDATE SET
                first_name  = source.first_name,
                last_name   = source.last_name,
                email       = source.email,
                country     = source.country
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (customer_id, first_name, last_name, email, country, signup_date)
            VALUES (source.customer_id, source.first_name, source.last_name,
                    source.email, source.country, source.signup_date);

        -- 3. fact_sales: new orders only. Orders whose product or customer
        --    is missing from the dimensions are skipped (inner joins) and
        --    reported by the verification script.
        INSERT INTO dbo.fact_sales
            (order_id, date_key, product_key, customer_key,
             quantity, unit_price, total_amount, load_date)
        SELECT
            s.order_id,
            d.date_key,
            p.product_key,
            c.customer_key,
            s.quantity,
            s.unit_price,
            s.total_amount,
            @LoadDate
        FROM stg.stg_orders s
        INNER JOIN dbo.dim_date    d ON d.full_date   = s.order_date
        INNER JOIN dbo.dim_product p ON p.product_id  = s.product_id
        INNER JOIN dbo.dim_customer c ON c.customer_id = s.customer_id
        WHERE NOT EXISTS (
            SELECT 1 FROM dbo.fact_sales f WHERE f.order_id = s.order_id
        );

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    -- Report what this run did, so the pipeline log shows it.
    SELECT
        (SELECT COUNT(*) FROM dbo.dim_product)  AS dim_product_rows,
        (SELECT COUNT(*) FROM dbo.dim_customer) AS dim_customer_rows,
        (SELECT COUNT(*) FROM dbo.dim_date)     AS dim_date_rows,
        (SELECT COUNT(*) FROM dbo.fact_sales)   AS fact_sales_rows;
END;
GO
