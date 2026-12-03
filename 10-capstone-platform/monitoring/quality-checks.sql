-- quality-checks.sql — Post-load data-quality checks (Project 10)
-- Run this in the DEDICATED SQL pool (retaildw) AFTER the master pipeline
-- finishes, as the last step of the daily run (or schedule it as a Synapse
-- SQL script). Every check returns one row with a PASS/FAIL verdict.
-- Anything FAIL needs a look before the next run — see the runbook.
--
-- These checks follow the pattern Project 08 (data quality &
-- observability) will standardize across the portfolio: every check is
-- one query, one verdict, and the verdicts are meant to be read by a
-- human every morning, not buried in a log file. Project 08 does not
-- exist yet — when it lands, these checks move into its framework and
-- this file becomes a thin wrapper that calls it.

-- ---------------------------------------------------------------------------
-- 1. Freshness — the fact table gained rows today.
--    FAIL means the load ran but loaded nothing (empty batch, or the
--    warehouse load silently skipped everything). Check the landing
--    container for today's batch first.
-- ---------------------------------------------------------------------------
SELECT
    'freshness' AS check_name,
    CASE WHEN COUNT(*) > 0 THEN 'PASS' ELSE 'FAIL' END AS verdict,
    COUNT(*) AS orders_loaded_today,
    'Expected: roughly the size of the new batch (about 500 for the default incremental batch).'
        AS detail
FROM dbo.fact_sales
WHERE load_date = CAST(GETDATE() AS DATE);
GO

-- ---------------------------------------------------------------------------
-- 2. Orphan orders — every fact row must join to a product, a customer
--    and a date. The load proc already skips orphans and counts them, so
--    this check should always be 0. A FAIL here means the load proc
--    changed, or someone loaded the fact table by hand.
-- ---------------------------------------------------------------------------
SELECT
    'orphan_orders' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS verdict,
    COUNT(*) AS orphan_rows,
    'Expected: 0. Orphans are skipped by usp_load_warehouse, so any row here is a surprise.'
        AS detail
FROM dbo.fact_sales AS f
LEFT JOIN dbo.dim_product  AS p ON p.product_key  = f.product_key
LEFT JOIN dbo.dim_customer AS c ON c.customer_key = f.customer_key
LEFT JOIN dbo.dim_date     AS d ON d.date_key     = f.date_key
WHERE p.product_key IS NULL
   OR c.customer_key IS NULL
   OR d.date_key IS NULL;
GO

-- ---------------------------------------------------------------------------
-- 3. Null amounts — no fact row may have a NULL total_amount or a
--    non-positive quantity. A FAIL means a bad order slipped past the
--    Silver validation in Project 02 — check the quarantine table.
-- ---------------------------------------------------------------------------
SELECT
    'null_or_bad_amounts' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS verdict,
    COUNT(*) AS bad_rows,
    'Expected: 0. Bad orders belong in the quarantine table, not the fact table.'
        AS detail
FROM dbo.fact_sales
WHERE total_amount IS NULL
   OR total_amount < 0
   OR quantity <= 0;
GO

-- ---------------------------------------------------------------------------
-- 4. Duplicate orders — order_id is the business key and must be unique
--    in the fact table. The load is idempotent (anti-join on order_id),
--    so a FAIL here means the fact table was loaded outside the proc.
-- ---------------------------------------------------------------------------
SELECT
    'duplicate_orders' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS verdict,
    COUNT(*) AS duplicate_order_ids,
    'Expected: 0. Each order_id appears once.'
        AS detail
FROM (
    SELECT order_id
    FROM dbo.fact_sales
    GROUP BY order_id
    HAVING COUNT(*) > 1
) AS dupes;
GO

-- ---------------------------------------------------------------------------
-- 5. Revenue reconciliation — the views must agree with the fact table.
--    This is the same check as sql/01-verify-capstone.sql blocks 2–4,
--    repeated here so the morning quality run is one script, not two.
--    FAIL means a view is stale — re-run 00-reporting-views.sql.
-- ---------------------------------------------------------------------------
SELECT
    'revenue_reconciliation' AS check_name,
    CASE WHEN
        (SELECT SUM(total_revenue) FROM rpt.vw_sales_daily)
          = (SELECT SUM(total_amount) FROM dbo.fact_sales)
        AND
        (SELECT SUM(total_revenue) FROM rpt.vw_sales_by_category)
          = (SELECT SUM(total_amount) FROM dbo.fact_sales)
    THEN 'PASS' ELSE 'FAIL' END AS verdict,
    (SELECT SUM(total_revenue) FROM rpt.vw_sales_daily)
      - (SELECT SUM(total_amount) FROM dbo.fact_sales) AS diff,
    'Expected: diff = 0.'
        AS detail;
GO

-- ---------------------------------------------------------------------------
-- 6. Quarantine is empty — the Silver layer quarantined nothing today.
--    This check reads the lake, not the warehouse, so run it in the
--    SERVERLESS pool (or a Databricks notebook), not here: the
--    quarantine table lives in the lakehouse database retail_lakehouse.
--    It is listed here so the morning run does not forget it.
--
--    SELECT COUNT(*) AS quarantined_orders
--    FROM retail_lakehouse.quarantine_orders;
--    Expected: 0. The table is overwritten on every Silver run, so it
--    always holds the latest run's quarantined rows — no date filter
--    needed. Any row means a bad order arrived — read its
--    _quarantine_reason before deciding whether the source data is wrong
--    or the validation rule is too strict.
-- ---------------------------------------------------------------------------
