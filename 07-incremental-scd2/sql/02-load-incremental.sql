-- 02-load-incremental.sql — Incremental Loads & SCD Type 2 (Project 07)
-- Creates dbo.usp_load_incremental, the stored procedure the ADF pipeline
-- calls after the staging tables are loaded. One call does the whole
-- incremental load for one source batch:
--   1. Backfill dim_date for every order date in staging.
--   2. SCD Type 2 for dim_product and dim_customer:
--        - staged rows newer than the watermark with a NEW business key
--          -> insert a new version (is_current = 1)
--        - staged rows newer than the watermark whose tracked attributes
--          changed -> close the old version, insert a new version
--        - current dim rows missing from the full staging snapshot
--          -> close as deleted (the source dropped the row)
--   3. INSERT new fact rows (idempotent: order_ids already in the fact
--      are skipped). The dim join is point-in-time: the fact points at
--      the dim version that was current on the order date, so a late
--      order still lands on the right version.
--   4. Advance the watermark per source table to MAX(updated_at) seen.
--   5. Write one audit row per source table to ctl.load_audit.
-- The whole load runs in one transaction: a failure rolls everything
-- back and the watermark does not move, so the next run retries the
-- same batch cleanly.
-- Run this once to create the procedure; the pipeline executes it per batch.

CREATE OR ALTER PROCEDURE dbo.usp_load_incremental
    @BatchDate DATE = NULL
AS
BEGIN
    SET NOCOUNT ON;
    -- Weekday numbering: 1 = Sunday .. 7 = Saturday (used by dim_date).
    SET DATEFIRST 7;
    SET @BatchDate = COALESCE(@BatchDate, CAST(GETDATE() AS DATE));

    DECLARE @RunStart DATETIME2(0) = SYSUTCDATETIME();
    -- A version that opens today was true until yesterday.
    DECLARE @CloseDate DATE = DATEADD(day, -1, @BatchDate);

    -- Watermarks as they stand before this run (NULL = never run).
    DECLARE @wm_products  DATETIME2(0) = (SELECT watermark_value FROM ctl.watermark WHERE source_name = 'products');
    DECLARE @wm_customers DATETIME2(0) = (SELECT watermark_value FROM ctl.watermark WHERE source_name = 'customers');
    DECLARE @wm_orders    DATETIME2(0) = (SELECT watermark_value FROM ctl.watermark WHERE source_name = 'orders');

    -- First-seen versions: on the backfill (watermark still 1900-01-01)
    -- a new key is effective from the beginning of history, so the
    -- historical orders in the backfill can join it point-in-time.
    -- Afterwards a new key is effective from its batch date.
    DECLARE @eff_products  DATE = CASE WHEN @wm_products  = '1900-01-01' THEN CAST('1900-01-01' AS DATE) ELSE @BatchDate END;
    DECLARE @eff_customers DATE = CASE WHEN @wm_customers = '1900-01-01' THEN CAST('1900-01-01' AS DATE) ELSE @BatchDate END;

    -- Staging row counts (what this batch delivered).
    DECLARE @stg_products  INT = (SELECT COUNT(*) FROM stg.stg_products);
    DECLARE @stg_customers INT = (SELECT COUNT(*) FROM stg.stg_customers);
    DECLARE @stg_orders    INT = (SELECT COUNT(*) FROM stg.stg_orders);

    -- Counters filled in below, one set per source table.
    DECLARE @p_new INT = 0, @p_changed INT = 0, @p_deleted INT = 0;
    DECLARE @c_new INT = 0, @c_changed INT = 0, @c_deleted INT = 0;
    DECLARE @o_new INT = 0, @o_skipped INT = 0;

    BEGIN TRY
        BEGIN TRANSACTION;

        -- ---------------------------------------------------------------
        -- 1. dim_date backfill from the order dates in this batch.
        -- ---------------------------------------------------------------
        DECLARE @minDate DATE = (SELECT MIN(order_date) FROM stg.stg_orders);
        DECLARE @maxDate DATE = (SELECT MAX(order_date) FROM stg.stg_orders);
        IF @minDate IS NOT NULL
        BEGIN
            ;WITH dates AS (
                SELECT DATEADD(day, n, @minDate) AS d
                FROM (
                    SELECT TOP (DATEDIFF(day, @minDate, @maxDate) + 1)
                        ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
                    FROM sys.all_objects
                ) nums
            )
            INSERT INTO dbo.dim_date
                (date_key, full_date, year_num, quarter_num, month_num,
                 month_name, day_num, day_of_week, day_name, is_weekend)
            SELECT
                YEAR(d) * 10000 + MONTH(d) * 100 + DAY(d),
                d,
                YEAR(d),
                DATEPART(quarter, d),
                MONTH(d),
                DATENAME(month, d),
                DAY(d),
                DATEPART(weekday, d),
                DATENAME(weekday, d),
                CASE WHEN DATEPART(weekday, d) IN (1, 7) THEN 1 ELSE 0 END
            FROM dates
            WHERE NOT EXISTS (SELECT 1 FROM dbo.dim_date WHERE full_date = dates.d);
        END

        -- ---------------------------------------------------------------
        -- 2a. dim_product — SCD Type 2.
        -- Only staged rows newer than the watermark are examined: that is
        -- the whole point of the watermark. Deletes are the exception —
        -- they are found by comparing the FULL staging snapshot against
        -- the current dim, because a deleted row has no new timestamp.
        -- ---------------------------------------------------------------

        -- Changed: close the old version ...
        UPDATE d
        SET effective_to = @CloseDate,
            is_current = 0
        FROM dbo.dim_product d
        JOIN stg.stg_products s
            ON s.product_id = d.product_id
        WHERE d.is_current = 1
          AND s.updated_at > @wm_products
          AND (ISNULL(s.product_name, '') <> ISNULL(d.product_name, '')
            OR ISNULL(s.category, '') <> ISNULL(d.category, '')
            OR ISNULL(s.unit_price, -1) <> ISNULL(d.unit_price, -1));
        SET @p_changed = @@ROWCOUNT;

        -- ... and open a new version for the same rows.
        INSERT INTO dbo.dim_product
            (product_id, product_name, category, unit_price,
             effective_from, effective_to, is_current, load_date)
        SELECT s.product_id, s.product_name, s.category, s.unit_price,
               @BatchDate, NULL, 1, @BatchDate
        FROM stg.stg_products s
        WHERE s.updated_at > @wm_products
          AND EXISTS (
              SELECT 1 FROM dbo.dim_product d
              WHERE d.product_id = s.product_id
                AND d.is_current = 0
                AND d.effective_to = @CloseDate);
        SET @p_new = @@ROWCOUNT;

        -- New business keys: no dim row at all yet. On the backfill the
        -- version is effective from the beginning of history (see the
        -- @eff_products note above); afterwards, from the batch date.
        INSERT INTO dbo.dim_product
            (product_id, product_name, category, unit_price,
             effective_from, effective_to, is_current, load_date)
        SELECT s.product_id, s.product_name, s.category, s.unit_price,
               @eff_products, NULL, 1, @BatchDate
        FROM stg.stg_products s
        WHERE s.updated_at > @wm_products
          AND NOT EXISTS (
              SELECT 1 FROM dbo.dim_product d
              WHERE d.product_id = s.product_id);
        SET @p_new = @p_new + @@ROWCOUNT;

        -- Deleted: in the current dim but missing from the full snapshot.
        UPDATE d
        SET effective_to = @CloseDate,
            is_current = 0
        FROM dbo.dim_product d
        WHERE d.is_current = 1
          AND NOT EXISTS (
              SELECT 1 FROM stg.stg_products s
              WHERE s.product_id = d.product_id);
        SET @p_deleted = @@ROWCOUNT;

        -- ---------------------------------------------------------------
        -- 2b. dim_customer — SCD Type 2 (same pattern).
        -- Tracked attributes: first_name, last_name, email, country.
        -- signup_date is not tracked: it never changes.
        -- ---------------------------------------------------------------

        UPDATE d
        SET effective_to = @CloseDate,
            is_current = 0
        FROM dbo.dim_customer d
        JOIN stg.stg_customers s
            ON s.customer_id = d.customer_id
        WHERE d.is_current = 1
          AND s.updated_at > @wm_customers
          AND (ISNULL(s.first_name, '') <> ISNULL(d.first_name, '')
            OR ISNULL(s.last_name, '') <> ISNULL(d.last_name, '')
            OR ISNULL(s.email, '') <> ISNULL(d.email, '')
            OR ISNULL(s.country, '') <> ISNULL(d.country, ''));
        SET @c_changed = @@ROWCOUNT;

        INSERT INTO dbo.dim_customer
            (customer_id, first_name, last_name, email, country,
             signup_date, effective_from, effective_to, is_current, load_date)
        SELECT s.customer_id, s.first_name, s.last_name, s.email, s.country,
               s.signup_date, @BatchDate, NULL, 1, @BatchDate
        FROM stg.stg_customers s
        WHERE s.updated_at > @wm_customers
          AND EXISTS (
              SELECT 1 FROM dbo.dim_customer d
              WHERE d.customer_id = s.customer_id
                AND d.is_current = 0
                AND d.effective_to = @CloseDate);
        SET @c_new = @@ROWCOUNT;

        INSERT INTO dbo.dim_customer
            (customer_id, first_name, last_name, email, country,
             signup_date, effective_from, effective_to, is_current, load_date)
        SELECT s.customer_id, s.first_name, s.last_name, s.email, s.country,
               s.signup_date, @eff_customers, NULL, 1, @BatchDate
        FROM stg.stg_customers s
        WHERE s.updated_at > @wm_customers
          AND NOT EXISTS (
              SELECT 1 FROM dbo.dim_customer d
              WHERE d.customer_id = s.customer_id);
        SET @c_new = @c_new + @@ROWCOUNT;

        UPDATE d
        SET effective_to = @CloseDate,
            is_current = 0
        FROM dbo.dim_customer d
        WHERE d.is_current = 1
          AND NOT EXISTS (
              SELECT 1 FROM stg.stg_customers s
              WHERE s.customer_id = d.customer_id);
        SET @c_deleted = @@ROWCOUNT;

        -- ---------------------------------------------------------------
        -- 3. fact_sales — new orders only, point-in-time dim join.
        -- An order joins the dim version that was current on its
        -- order_date, so a late-arriving order still lands on the right
        -- version. Orders whose product or customer has no version valid
        -- on the order date are skipped and counted (orphans).
        -- ---------------------------------------------------------------
        SELECT @o_skipped = COUNT(*)
        FROM stg.stg_orders s
        WHERE NOT EXISTS (SELECT 1 FROM dbo.fact_sales f WHERE f.order_id = s.order_id)
          AND (
              NOT EXISTS (
                  SELECT 1 FROM dbo.dim_product d
                  WHERE d.product_id = s.product_id
                    AND s.order_date >= d.effective_from
                    AND s.order_date <= ISNULL(d.effective_to, '9999-12-31'))
              OR NOT EXISTS (
                  SELECT 1 FROM dbo.dim_customer d
                  WHERE d.customer_id = s.customer_id
                    AND s.order_date >= d.effective_from
                    AND s.order_date <= ISNULL(d.effective_to, '9999-12-31'))
          );

        INSERT INTO dbo.fact_sales
            (order_id, date_key, product_key, customer_key,
             quantity, unit_price, total_amount, load_date)
        SELECT
            s.order_id,
            YEAR(s.order_date) * 10000 + MONTH(s.order_date) * 100 + DAY(s.order_date),
            dp.product_key,
            dc.customer_key,
            s.quantity,
            s.unit_price,
            s.total_amount,
            @BatchDate
        FROM stg.stg_orders s
        JOIN dbo.dim_product dp
            ON dp.product_id = s.product_id
           AND s.order_date >= dp.effective_from
           AND s.order_date <= ISNULL(dp.effective_to, '9999-12-31')
        JOIN dbo.dim_customer dc
            ON dc.customer_id = s.customer_id
           AND s.order_date >= dc.effective_from
           AND s.order_date <= ISNULL(dc.effective_to, '9999-12-31')
        WHERE NOT EXISTS (
            SELECT 1 FROM dbo.fact_sales f WHERE f.order_id = s.order_id);
        SET @o_new = @@ROWCOUNT;

        -- ---------------------------------------------------------------
        -- 4. Advance the watermarks to the newest updated_at seen.
        -- Only move forward: a batch with no new rows leaves the
        -- watermark where it was.
        -- ---------------------------------------------------------------
        DECLARE @new_wm_products  DATETIME2(0) = (SELECT MAX(updated_at) FROM stg.stg_products);
        DECLARE @new_wm_customers DATETIME2(0) = (SELECT MAX(updated_at) FROM stg.stg_customers);
        DECLARE @new_wm_orders    DATETIME2(0) = (SELECT MAX(updated_at) FROM stg.stg_orders);

        UPDATE ctl.watermark
        SET watermark_value = @new_wm_products, last_updated = SYSUTCDATETIME()
        WHERE source_name = 'products' AND @new_wm_products > watermark_value;
        UPDATE ctl.watermark
        SET watermark_value = @new_wm_customers, last_updated = SYSUTCDATETIME()
        WHERE source_name = 'customers' AND @new_wm_customers > watermark_value;
        UPDATE ctl.watermark
        SET watermark_value = @new_wm_orders, last_updated = SYSUTCDATETIME()
        WHERE source_name = 'orders' AND @new_wm_orders > watermark_value;

        -- ---------------------------------------------------------------
        -- 5. Audit rows — one per source table.
        -- ---------------------------------------------------------------
        INSERT INTO ctl.load_audit
            (run_start, batch_date, source_name, rows_staged, rows_new,
             rows_changed, rows_deleted, rows_skipped,
             watermark_before, watermark_after)
        VALUES
            (@RunStart, @BatchDate, 'products', @stg_products, @p_new,
             @p_changed, @p_deleted, 0,
             @wm_products, @new_wm_products),
            (@RunStart, @BatchDate, 'customers', @stg_customers, @c_new,
             @c_changed, @c_deleted, 0,
             @wm_customers, @new_wm_customers),
            (@RunStart, @BatchDate, 'orders', @stg_orders, @o_new,
             0, 0, @o_skipped,
             @wm_orders, @new_wm_orders);

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        -- The watermark did not move, so the next run retries this batch.
        THROW;
    END CATCH
END
GO
