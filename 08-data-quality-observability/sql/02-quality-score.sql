-- 02-quality-score.sql — Data quality & observability (Project 08)
-- Two views over the check history in dq.dq_check_results:
--   dq.vw_latest_check_summary — the newest result of each rule
--   dq.vw_data_quality_score   — one row per run: rules passed, score %
--
-- The quality score is the share of evaluated rules that passed on a run:
--   score = 100.0 * checks_passed / checks_total
-- It is a simple, explainable number: 100 means every rule passed, 0
-- means every rule failed. It is NOT a row-level metric — for the share
-- of bad rows, see the violations column (or dq.dq_quarantine).

-- ---------------------------------------------------------------------------
-- Latest result of each rule (one row per check_id).
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW dq.vw_latest_check_summary AS
SELECT
    check_id,
    check_name,
    severity,
    status,
    rows_checked,
    violations,
    details,
    run_date,
    checked_at
FROM (
    SELECT
        check_id, check_name, severity, status, rows_checked, violations,
        details, run_date, checked_at,
        ROW_NUMBER() OVER (PARTITION BY check_id ORDER BY checked_at DESC) AS rn
    FROM dq.dq_check_results
) AS latest
WHERE rn = 1;
GO

-- ---------------------------------------------------------------------------
-- Quality score per run (one row per run_date + check_run_id).
-- ---------------------------------------------------------------------------
CREATE OR ALTER VIEW dq.vw_data_quality_score AS
SELECT
    check_run_id,
    run_date,
    MAX(checked_at) AS checked_at,
    COUNT(*) AS checks_total,
    SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS checks_passed,
    SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS checks_failed,
    SUM(violations) AS violations_total,
    CAST(100.0 * SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END)
         / NULLIF(COUNT(*), 0) AS DECIMAL(5,1)) AS quality_score
FROM dq.dq_check_results
WHERE status IN ('PASS', 'FAIL')  -- SKIPPED rules do not count either way
GROUP BY check_run_id, run_date;
GO
