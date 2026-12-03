-- 00-create-schema.sql — Data quality & observability (Project 08)
-- Run this in the Azure SQL database (retaildw) AFTER Project 01's
-- sql/00-create-schema.sql, which creates the stg.* staging tables and
-- the dbo star schema this project checks.
-- Creates:
--   dq.dq_check_results — one row per rule per run (the check history)
--   dq.dq_quarantine    — one row per bad order found (the quarantine)
-- Safe to re-run: every object is created IF NOT EXISTS.

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'dq')
    EXEC('CREATE SCHEMA dq');
GO

-- ---------------------------------------------------------------------------
-- Check history: one row per rule per run. check_run_id groups the six
-- rules that ran together; run_date is the business date of the load
-- (not the wall-clock time) so a re-run of the same day is easy to spot.
-- ---------------------------------------------------------------------------
IF OBJECT_ID('dq.dq_check_results', 'U') IS NULL
BEGIN
    CREATE TABLE dq.dq_check_results (
        result_id     INT            IDENTITY(1,1) NOT NULL,
        check_run_id  UNIQUEIDENTIFIER NOT NULL,   -- one GUID per pipeline run
        run_date      DATE           NOT NULL,     -- business date of the load
        check_id      CHAR(3)        NOT NULL,     -- R01..R06, same as checks/rules.py
        check_name    NVARCHAR(100)  NOT NULL,
        severity      NVARCHAR(20)   NOT NULL,     -- blocking | warning
        status        NVARCHAR(20)   NOT NULL,     -- PASS | FAIL | SKIPPED
        rows_checked  INT            NOT NULL,
        violations    INT            NOT NULL,
        details       NVARCHAR(500)  NULL,
        checked_at    DATETIME2      NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_dq_check_results PRIMARY KEY (result_id)
    );
    CREATE INDEX IX_dq_check_results_run
        ON dq.dq_check_results (run_date, check_run_id, check_id);
END
GO

-- ---------------------------------------------------------------------------
-- Quarantine: one row per bad order, with the rule that caught it and the
-- reason. Bad rows are kept OUT of the gold tables and live here until
-- someone fixes the source and reloads. Payload is the full source row
-- as JSON so the quarantine is self-describing.
-- ---------------------------------------------------------------------------
IF OBJECT_ID('dq.dq_quarantine', 'U') IS NULL
BEGIN
    CREATE TABLE dq.dq_quarantine (
        quarantine_id INT            IDENTITY(1,1) NOT NULL,
        check_run_id  UNIQUEIDENTIFIER NOT NULL,
        run_date      DATE           NOT NULL,
        check_id      CHAR(3)        NOT NULL,     -- rule that caught the row
        order_id      INT            NULL,         -- NULL when the id itself is bad
        customer_id   INT            NULL,
        product_id    INT            NULL,
        reason        NVARCHAR(500)  NOT NULL,
        payload       NVARCHAR(MAX)  NULL,         -- source row as key=value text
        quarantined_at DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_dq_quarantine PRIMARY KEY (quarantine_id)
        -- No unique constraint: usp_quarantine_bad_rows deletes the day's
        -- rows first and re-inserts, so a re-run replaces the quarantine
        -- instead of colliding on it (order_id can itself be NULL).
    );
    CREATE INDEX IX_dq_quarantine_run
        ON dq.dq_quarantine (run_date, check_id);
END
GO
