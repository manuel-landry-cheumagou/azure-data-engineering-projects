-- 00-control-tables.sql — Incremental Loads & SCD Type 2 (Project 07)
-- Run this in the Azure SQL database (incrementaldw) BEFORE the first
-- pipeline run. Creates the framework's control tables:
--   ctl.watermark — one high-water mark per source table. The load only
--                   processes staged rows newer than the watermark.
--   ctl.load_audit — one row per source table per run: what the load saw,
--                    what it inserted/changed/deleted, and where the
--                    watermark moved. This is the first place to look
--                    when a run looks wrong.
-- Safe to re-run: every object is created IF NOT EXISTS, and the seed
-- rows are inserted only if missing.

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'ctl')
    EXEC('CREATE SCHEMA ctl');
GO

IF OBJECT_ID('ctl.watermark', 'U') IS NULL
BEGIN
    CREATE TABLE ctl.watermark (
        source_name     NVARCHAR(50)  NOT NULL,   -- 'products', 'customers', 'orders'
        watermark_value DATETIME2(0)  NULL,       -- high-water mark (max updated_at processed)
        last_updated    DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_watermark PRIMARY KEY (source_name)
    );
END
GO

-- Seed one row per source table. The 1900-01-01 watermark means "nothing
-- processed yet", so the very first run loads everything (the backfill).
IF NOT EXISTS (SELECT 1 FROM ctl.watermark WHERE source_name = 'products')
    INSERT INTO ctl.watermark (source_name, watermark_value) VALUES ('products', '1900-01-01');
IF NOT EXISTS (SELECT 1 FROM ctl.watermark WHERE source_name = 'customers')
    INSERT INTO ctl.watermark (source_name, watermark_value) VALUES ('customers', '1900-01-01');
IF NOT EXISTS (SELECT 1 FROM ctl.watermark WHERE source_name = 'orders')
    INSERT INTO ctl.watermark (source_name, watermark_value) VALUES ('orders', '1900-01-01');
GO

IF OBJECT_ID('ctl.load_audit', 'U') IS NULL
BEGIN
    CREATE TABLE ctl.load_audit (
        audit_id         INT IDENTITY(1,1) NOT NULL,
        run_start        DATETIME2(0)  NOT NULL,   -- when usp_load_incremental started
        batch_date       DATE          NOT NULL,   -- the source batch processed
        source_name      NVARCHAR(50)  NOT NULL,   -- 'products', 'customers', 'orders'
        rows_staged      INT           NOT NULL DEFAULT 0,  -- rows in staging for this batch
        rows_new         INT           NOT NULL DEFAULT 0,  -- new dim versions / new facts
        rows_changed     INT           NOT NULL DEFAULT 0,  -- old dim versions closed
        rows_deleted     INT           NOT NULL DEFAULT 0,  -- dim versions closed as deleted
        rows_skipped     INT           NOT NULL DEFAULT 0,  -- e.g. orphan orders with no dim match
        watermark_before DATETIME2(0)  NULL,
        watermark_after  DATETIME2(0)  NULL,
        CONSTRAINT PK_load_audit PRIMARY KEY (audit_id)
    );
    CREATE INDEX IX_load_audit_batch ON ctl.load_audit (batch_date, source_name);
END
GO
