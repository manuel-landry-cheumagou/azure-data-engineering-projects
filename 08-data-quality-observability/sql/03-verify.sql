-- 03-verify.sql — Data quality & observability (Project 08)
-- Run after a pipeline run (clean data first, then faulty data) to check
-- that the quality framework recorded what it should have.
-- Expected results are for the default generated data:
--   clean run:  5,000 orders -> all six rules PASS, score 100.0, 0 quarantined
--   faulty run (pipeline demo, --faults orphans,negatives): R04 and R05
--               FAIL, the rest PASS; 10 rows quarantined (5 orphans + 5
--               negative). The 5 negative orders DID reach fact_sales
--               before the checks ran (checks run after the load — see
--               query 7); the orphans never loaded (inner join skips them).
--   local runner (full --inject-faults): R02, R03, R04, R05 FAIL; R01 and
--               R06 PASS; 20 rows quarantined across four files.

-- 1. Latest quality score per run (one row per pipeline run).
SELECT * FROM dq.vw_data_quality_score ORDER BY checked_at DESC;
GO

-- 2. Latest result of each rule.
SELECT check_id, check_name, status, rows_checked, violations, run_date
FROM dq.vw_latest_check_summary
ORDER BY check_id;
GO

-- 3. Full history of the most recent run (six rows).
SELECT TOP (6) check_run_id, run_date, check_id, status, rows_checked,
       violations, details, checked_at
FROM dq.dq_check_results
ORDER BY checked_at DESC, check_id;
GO

-- 4. What was quarantined, and why (empty after a clean run).
SELECT run_date, check_id, order_id, customer_id, product_id, reason
FROM dq.dq_quarantine
ORDER BY quarantined_at DESC, check_id, order_id;
GO

-- 5. Quarantine counts by rule for the latest run date.
SELECT check_id, COUNT(*) AS quarantined_rows
FROM dq.dq_quarantine
WHERE run_date = (SELECT MAX(run_date) FROM dq.dq_quarantine)
GROUP BY check_id
ORDER BY check_id;
GO

-- 6. Pass rate per rule over all runs (which rule fails most often?).
SELECT check_id,
       COUNT(*) AS runs,
       SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed,
       CAST(100.0 * SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END)
            / COUNT(*) AS DECIMAL(5,1)) AS pass_rate_pct,
       SUM(violations) AS total_violations
FROM dq.dq_check_results
WHERE status IN ('PASS', 'FAIL')
GROUP BY check_id
ORDER BY check_id;
GO

-- 7. Detect vs prevent: which quarantined orders already reached gold?
--    The checks run AFTER the load, so a bad row that the load accepts
--    (a negative amount — no CHECK constraint stops it) is already in
--    fact_sales by the time the check fails. Orphans never load (the gold
--    load inner-joins to the dimensions, so they are skipped).
--    Expected after the orphans+negatives demo: 5 (the negatives).
--    If that number bothers you, the fix is to check staging BEFORE the
--    gold load and gate it — Project 07's framework is the place for it.
--    The remediation for a row found here: fix the source, delete the
--    fact row, reload.
SELECT f.order_id, f.total_amount, q.check_id, q.reason
FROM dbo.fact_sales f
JOIN dq.dq_quarantine q ON q.order_id = f.order_id;
GO
