-- 01-log-results.sql — Data quality & observability (Project 08)
-- Three procedures, all in the same file because they work as a unit:
--   dq.usp_log_check_result      — writes one rule result to the history
--   dbo.usp_run_quality_checks   — runs R01..R06 against the staging and
--                                   gold tables, logs each result, and
--                                   fails (RAISERROR) when a blocking rule
--                                   fails and @FailOnViolation = 1
--   dbo.usp_quarantine_bad_rows  — copies the offending rows into
--                                   dq.dq_quarantine (run by ADF on the
--                                   failure path of the check activity)
--
-- Rule ids and meanings match checks/rules.py exactly. If you change a
-- rule in one place, change it in the other — a rule that exists in only
-- one runner is a rule that will drift.
--
-- Note on R02: the staging tables in Project 01 declare their key
-- columns NOT NULL, so a null key fails the Copy activity before it ever
-- reaches these checks. R02 in SQL guards against loads that bypass the
-- Copy (direct inserts, future nullable columns); the Python runner
-- (checks/) is the one that catches nulls in the files before upload.

-- ---------------------------------------------------------------------------
-- dq.usp_log_check_result — one row of check history.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dq.usp_log_check_result
    @CheckRunId   UNIQUEIDENTIFIER,
    @RunDate      DATE,
    @CheckId      CHAR(3),
    @CheckName    NVARCHAR(100),
    @Severity     NVARCHAR(20),
    @Status       NVARCHAR(20),
    @RowsChecked  INT,
    @Violations   INT,
    @Details      NVARCHAR(500)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dq.dq_check_results
        (check_run_id, run_date, check_id, check_name, severity, status,
         rows_checked, violations, details)
    VALUES
        (@CheckRunId, @RunDate, @CheckId, @CheckName, @Severity, @Status,
         @RowsChecked, @Violations, @Details);
END
GO

-- ---------------------------------------------------------------------------
-- dbo.usp_run_quality_checks — run all six rules, log, summarise, fail.
-- No explicit transaction: each rule's INSERT commits on its own, so the
-- history survives even when the final RAISERROR fails the activity.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dbo.usp_run_quality_checks
    @LoadDate       DATE = NULL,  -- business date; defaults to today (UTC)
    @FreshnessDays  INT  = 7,     -- R06: max age of the newest order, in days
    @FailOnViolation BIT = 1      -- 1 = RAISERROR when a blocking rule fails
AS
BEGIN
    SET NOCOUNT ON;

    IF @LoadDate IS NULL
        SET @LoadDate = CAST(GETUTCDATE() AS DATE);

    DECLARE @RunId UNIQUEIDENTIFIER = NEWID();
    DECLARE @RowsChecked INT;
    DECLARE @Violations INT;
    DECLARE @Details NVARCHAR(500);
    DECLARE @Status NVARCHAR(20);
    DECLARE @BlockingFailures INT = 0;

    -- R01 — Row count: staging-to-gold reconciliation.
    -- Every order whose dimensions exist must have made it into the fact
    -- table, and neither dimension may be empty (an empty dim means the
    -- load itself broke, not the data).
    DECLARE @DimEmpty INT = 0;
    IF (SELECT COUNT(*) FROM dbo.dim_product) = 0 SET @DimEmpty = @DimEmpty + 1;
    IF (SELECT COUNT(*) FROM dbo.dim_customer) = 0 SET @DimEmpty = @DimEmpty + 1;
    SELECT
        @RowsChecked = COUNT(*),
        @Violations = COUNT(*) - COUNT(f.order_id) + @DimEmpty
    FROM stg.stg_orders o
    LEFT JOIN dbo.fact_sales f ON f.order_id = o.order_id
    WHERE EXISTS (SELECT 1 FROM dbo.dim_product p WHERE p.product_id = o.product_id)
      AND EXISTS (SELECT 1 FROM dbo.dim_customer c WHERE c.customer_id = o.customer_id);
    -- COUNT(*) - COUNT(f.order_id) counts orders with dims that never
    -- reached the fact table (the LEFT JOIN produces NULL fact rows).
    -- With clean data this is 0: orphans are excluded by the EXISTS
    -- filters above, and R04 names them instead.
    SET @Status = CASE WHEN @Violations = 0 THEN 'PASS' ELSE 'FAIL' END;
    SET @Details = CONCAT('Orders with dims present but missing from ',
                          'fact_sales, plus empty dimensions: ', @Violations,
                          ' violation(s).');
    IF @Status = 'FAIL' SET @BlockingFailures = @BlockingFailures + 1;
    EXEC dq.usp_log_check_result @RunId, @LoadDate, 'R01',
        'row_count_vs_source', 'blocking', @Status,
        @RowsChecked, @Violations, @Details;

    -- R02 — No null keys in the staging tables.
    SELECT
        @RowsChecked = (SELECT COUNT(*) FROM stg.stg_orders)
                     + (SELECT COUNT(*) FROM stg.stg_products)
                     + (SELECT COUNT(*) FROM stg.stg_customers),
        @Violations =
            (SELECT COUNT(*) FROM stg.stg_orders
              WHERE order_id IS NULL OR customer_id IS NULL OR product_id IS NULL)
          + (SELECT COUNT(*) FROM stg.stg_products WHERE product_id IS NULL)
          + (SELECT COUNT(*) FROM stg.stg_customers WHERE customer_id IS NULL);
    SET @Status = CASE WHEN @Violations = 0 THEN 'PASS' ELSE 'FAIL' END;
    SET @Details = 'Key columns (order_id, customer_id, product_id) must never be null.';
    IF @Status = 'FAIL' SET @BlockingFailures = @BlockingFailures + 1;
    EXEC dq.usp_log_check_result @RunId, @LoadDate, 'R02',
        'no_null_keys', 'blocking', @Status,
        @RowsChecked, @Violations, @Details;

    -- R03 — Uniqueness: one row per order_id, one row per customer email.
    SELECT
        @RowsChecked = (SELECT COUNT(*) FROM stg.stg_orders)
                     + (SELECT COUNT(*) FROM stg.stg_customers),
        @Violations =
            (SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM stg.stg_orders)
          + (SELECT COUNT(*) - COUNT(DISTINCT LOWER(email))
               FROM stg.stg_customers WHERE email IS NOT NULL);
    SET @Status = CASE WHEN @Violations = 0 THEN 'PASS' ELSE 'FAIL' END;
    SET @Details = 'order_id must be unique in staging; email must be unique in customers.';
    IF @Status = 'FAIL' SET @BlockingFailures = @BlockingFailures + 1;
    EXEC dq.usp_log_check_result @RunId, @LoadDate, 'R03',
        'unique_keys', 'blocking', @Status,
        @RowsChecked, @Violations, @Details;

    -- R04 — Referential integrity: every order points at a real product
    -- and a real customer.
    SELECT
        @RowsChecked = COUNT(*),
        @Violations = ISNULL(SUM(CASE
            WHEN NOT EXISTS (SELECT 1 FROM stg.stg_customers c
                              WHERE c.customer_id = o.customer_id)
              OR NOT EXISTS (SELECT 1 FROM stg.stg_products p
                              WHERE p.product_id = o.product_id)
            THEN 1 ELSE 0 END), 0)
    FROM stg.stg_orders o;
    SET @Status = CASE WHEN @Violations = 0 THEN 'PASS' ELSE 'FAIL' END;
    SET @Details = 'Every order''s customer_id and product_id must exist in staging.';
    IF @Status = 'FAIL' SET @BlockingFailures = @BlockingFailures + 1;
    EXEC dq.usp_log_check_result @RunId, @LoadDate, 'R04',
        'referential_integrity', 'blocking', @Status,
        @RowsChecked, @Violations, @Details;

    -- R05 — Valid ranges: quantities and amounts > 0, and
    -- total_amount = quantity x unit_price (to the cent).
    SELECT
        @RowsChecked = COUNT(*),
        @Violations = ISNULL(SUM(CASE
            WHEN quantity <= 0 OR unit_price <= 0 OR total_amount <= 0
              OR ABS(total_amount
                     - ROUND(CAST(quantity AS DECIMAL(12,2)) * unit_price, 2)) > 0.01
            THEN 1 ELSE 0 END), 0)
    FROM stg.stg_orders;
    SET @Status = CASE WHEN @Violations = 0 THEN 'PASS' ELSE 'FAIL' END;
    SET @Details = 'quantity, unit_price and total_amount must be > 0; total must equal quantity x unit_price.';
    IF @Status = 'FAIL' SET @BlockingFailures = @BlockingFailures + 1;
    EXEC dq.usp_log_check_result @RunId, @LoadDate, 'R05',
        'valid_ranges', 'blocking', @Status,
        @RowsChecked, @Violations, @Details;

    -- R06 — Freshness: the newest order is no older than @FreshnessDays
    -- before the load date. A daily feed that stops arriving must fail
    -- loudly instead of silently loading stale data.
    DECLARE @MaxDate DATE;
    SELECT @RowsChecked = COUNT(*), @MaxDate = MAX(order_date)
    FROM stg.stg_orders;
    SET @Violations = CASE
        WHEN @MaxDate IS NULL THEN 1
        WHEN @MaxDate < DATEADD(day, -@FreshnessDays, @LoadDate) THEN 1
        ELSE 0 END;
    SET @Status = CASE WHEN @Violations = 0 THEN 'PASS' ELSE 'FAIL' END;
    SET @Details = CONCAT('Newest order date: ',
                          ISNULL(CONVERT(NVARCHAR(10), @MaxDate, 120), 'none'),
                          ' (limit: ', @FreshnessDays, ' days before ',
                          CONVERT(NVARCHAR(10), @LoadDate, 120), ').');
    IF @Status = 'FAIL' SET @BlockingFailures = @BlockingFailures + 1;
    EXEC dq.usp_log_check_result @RunId, @LoadDate, 'R06',
        'freshness', 'blocking', @Status,
        @RowsChecked, @Violations, @Details;

    -- Summary result set, so the ADF activity output shows the run.
    SELECT
        check_run_id, run_date, check_id, check_name, severity, status,
        rows_checked, violations, details, checked_at
    FROM dq.dq_check_results
    WHERE check_run_id = @RunId
    ORDER BY check_id;

    -- Fail the activity (and the pipeline run) when a blocking rule failed.
    -- The history above is already committed, and the ADF failure path
    -- (usp_quarantine_bad_rows) runs next.
    IF @FailOnViolation = 1 AND @BlockingFailures > 0
    BEGIN
        RAISERROR('Data quality checks failed: %d blocking rule(s) failed for run date %s. See dq.dq_check_results.',
                  16, 1, @BlockingFailures, CONVERT(NVARCHAR(10), @LoadDate, 120));
    END
END
GO

-- ---------------------------------------------------------------------------
-- dbo.usp_quarantine_bad_rows — copy the offending rows to dq_quarantine.
-- Run by ADF on the failure path of Run_Quality_Checks (dependsOn: Failed).
-- Deletes the day's rows first, so a re-run replaces the quarantine
-- instead of duplicating it. R06 has no rows to quarantine (it is an
-- aggregate check), so it contributes nothing here.
-- ---------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dbo.usp_quarantine_bad_rows
    @LoadDate   DATE = NULL,
    @CheckRunId UNIQUEIDENTIFIER = NULL
AS
BEGIN
    SET NOCOUNT ON;

    IF @LoadDate IS NULL
        SET @LoadDate = CAST(GETUTCDATE() AS DATE);
    IF @CheckRunId IS NULL
        SET @CheckRunId = NEWID();

    DELETE FROM dq.dq_quarantine WHERE run_date = @LoadDate;

    -- R02 — null keys.
    INSERT INTO dq.dq_quarantine
        (check_run_id, run_date, check_id, order_id, customer_id, product_id,
         reason, payload)
    SELECT @CheckRunId, @LoadDate, 'R02',
           o.order_id, o.customer_id, o.product_id,
           CONCAT('null key: ',
                  CASE WHEN o.order_id IS NULL THEN 'order_id ' ELSE '' END,
                  CASE WHEN o.customer_id IS NULL THEN 'customer_id ' ELSE '' END,
                  CASE WHEN o.product_id IS NULL THEN 'product_id' ELSE '' END),
           CONCAT('order_id=', ISNULL(CONVERT(NVARCHAR(20), o.order_id), ''),
                  '; customer_id=', ISNULL(CONVERT(NVARCHAR(20), o.customer_id), ''),
                  '; product_id=', ISNULL(CONVERT(NVARCHAR(20), o.product_id), ''),
                  '; order_date=', ISNULL(CONVERT(NVARCHAR(10), o.order_date, 120), ''),
                  '; quantity=', ISNULL(CONVERT(NVARCHAR(20), o.quantity), ''),
                  '; total_amount=', ISNULL(CONVERT(NVARCHAR(20), o.total_amount), ''))
    FROM stg.stg_orders o
    WHERE o.order_id IS NULL OR o.customer_id IS NULL OR o.product_id IS NULL;

    -- R03 — duplicate order_ids (one quarantine row per duplicated id).
    INSERT INTO dq.dq_quarantine
        (check_run_id, run_date, check_id, order_id, customer_id, product_id,
         reason, payload)
    SELECT @CheckRunId, @LoadDate, 'R03',
           o.order_id, MIN(o.customer_id), MIN(o.product_id),
           CONCAT('duplicate order_id (', COUNT(*), ' copies in staging)'),
           CONCAT('order_id=', CONVERT(NVARCHAR(20), o.order_id),
                  '; copies=', COUNT(*))
    FROM stg.stg_orders o
    WHERE o.order_id IS NOT NULL
    GROUP BY o.order_id
    HAVING COUNT(*) > 1;

    -- R04 — orphan orders.
    INSERT INTO dq.dq_quarantine
        (check_run_id, run_date, check_id, order_id, customer_id, product_id,
         reason, payload)
    SELECT @CheckRunId, @LoadDate, 'R04',
           o.order_id, o.customer_id, o.product_id,
           CONCAT('orphan order: ',
                  CASE WHEN NOT EXISTS (SELECT 1 FROM stg.stg_customers c
                                        WHERE c.customer_id = o.customer_id)
                       THEN CONCAT('customer_id ', o.customer_id, ' not in customers; ') ELSE '' END,
                  CASE WHEN NOT EXISTS (SELECT 1 FROM stg.stg_products p
                                        WHERE p.product_id = o.product_id)
                       THEN CONCAT('product_id ', o.product_id, ' not in products') ELSE '' END),
           CONCAT('order_id=', ISNULL(CONVERT(NVARCHAR(20), o.order_id), ''),
                  '; customer_id=', ISNULL(CONVERT(NVARCHAR(20), o.customer_id), ''),
                  '; product_id=', ISNULL(CONVERT(NVARCHAR(20), o.product_id), ''),
                  '; order_date=', ISNULL(CONVERT(NVARCHAR(10), o.order_date, 120), ''),
                  '; total_amount=', ISNULL(CONVERT(NVARCHAR(20), o.total_amount), ''))
    FROM stg.stg_orders o
    WHERE NOT EXISTS (SELECT 1 FROM stg.stg_customers c
                      WHERE c.customer_id = o.customer_id)
       OR NOT EXISTS (SELECT 1 FROM stg.stg_products p
                      WHERE p.product_id = o.product_id);

    -- R05 — invalid ranges / bad arithmetic.
    INSERT INTO dq.dq_quarantine
        (check_run_id, run_date, check_id, order_id, customer_id, product_id,
         reason, payload)
    SELECT @CheckRunId, @LoadDate, 'R05',
           o.order_id, o.customer_id, o.product_id,
           CONCAT('invalid amounts: ',
                  CASE WHEN o.quantity <= 0 THEN CONCAT('quantity ', o.quantity, ' not > 0; ') ELSE '' END,
                  CASE WHEN o.unit_price <= 0 THEN CONCAT('unit_price ', o.unit_price, ' not > 0; ') ELSE '' END,
                  CASE WHEN o.total_amount <= 0 THEN CONCAT('total_amount ', o.total_amount, ' not > 0; ') ELSE '' END,
                  CASE WHEN ABS(o.total_amount - ROUND(CAST(o.quantity AS DECIMAL(12,2)) * o.unit_price, 2)) > 0.01
                       THEN CONCAT('total ', o.total_amount, ' != quantity x unit_price (',
                                   ROUND(CAST(o.quantity AS DECIMAL(12,2)) * o.unit_price, 2), ')')
                       ELSE '' END),
           CONCAT('order_id=', ISNULL(CONVERT(NVARCHAR(20), o.order_id), ''),
                  '; quantity=', ISNULL(CONVERT(NVARCHAR(20), o.quantity), ''),
                  '; unit_price=', ISNULL(CONVERT(NVARCHAR(20), o.unit_price), ''),
                  '; total_amount=', ISNULL(CONVERT(NVARCHAR(20), o.total_amount), ''))
    FROM stg.stg_orders o
    WHERE o.quantity <= 0 OR o.unit_price <= 0 OR o.total_amount <= 0
       OR ABS(o.total_amount - ROUND(CAST(o.quantity AS DECIMAL(12,2)) * o.unit_price, 2)) > 0.01;

    -- How many rows were quarantined, by rule.
    SELECT check_id, COUNT(*) AS quarantined_rows
    FROM dq.dq_quarantine
    WHERE run_date = @LoadDate AND check_run_id = @CheckRunId
    GROUP BY check_id
    ORDER BY check_id;
END
GO
