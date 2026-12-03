# Capstone runbook — daily schedule and morning checks

## Daily schedule (UTC)

| Time | What runs | Where to watch it |
|---|---|---|
| 02:00 | `pl_capstone_daily` starts (trigger `trg_capstone_daily_0200utc`) | ADF Monitor → Pipeline runs |
| 02:00–02:30 | Project 01 ingest, then the four Databricks notebooks, then the Synapse warehouse load | Same ADF run — one row per stage |
| 02:30 | Power BI dataset refresh (scheduled refresh, see `powerbi/report-spec.md`) | Power BI workspace → Datasets → Refresh history |
| Morning | You check the run (below) | ADF Monitor + the checks in `sql/01-verify-capstone.sql` |

Total runtime for the default demo data is roughly 20–30 minutes:
a few minutes for the ADF copies, about 5 minutes per notebook
(cluster start-up dominates), a few minutes for the warehouse load.
If a run takes over an hour, something is stuck — check the Databricks
cluster first (a cluster that failed to start is the usual cause).

## Morning check (5 minutes)

1. **ADF Monitor → Pipeline runs → `pl_capstone_daily`.** The latest
   run should say **Succeeded** and show all six stages green. If it
   says Failed, go to "When a stage fails" below — do not just re-run
   it blind, or you will load the same batch twice (the loads are
   idempotent, so a re-run is safe, but you want to know *why* it
   failed first).
2. **Run the verify script** (`sql/01-verify-capstone.sql`) in the
   Synapse dedicated pool. All four reconciliation checks should show
   `diff = 0`, and the fact row count should be higher than yesterday
   by roughly the size of the new batch (about 500 orders for the
   default incremental batch).
3. **Open the Power BI report.** The Overview page should show
   yesterday's date as the latest day, and total revenue should have
   moved. If the report still shows the day before, the dataset
   refresh failed — check Refresh history in the Power BI workspace.
4. **Glance at the quality checks** (`monitoring/quality-checks.sql`).
   Zero quarantined orders and zero orphan orders is a clean day.
   Anything above zero is worth a look before the next run.

## When a stage fails

Find the failed activity in the ADF run — the stage name tells you
where to look. Fix the cause, then re-run the pipeline from the failed
activity (ADF Monitor → the failed run → "Rerun from failed activity").
All six stages are idempotent, so a re-run never double-counts an order.

| Failed stage | Most likely cause | Fix |
|---|---|---|
| Run_Retail_ETL | Landing files missing, or the storage key changed | Check the landing container has today's batch; check the Key Vault secret the factory reads |
| Run_Bronze_Ingest | Databricks cluster failed to start (quota, or the workspace is out of trial DBUs) | Check Compute in the Databricks workspace; check the subscription's vCPU quota and the trial DBU balance |
| Run_Silver_Clean | A bad order in the new batch (negative quantity, unknown product) | Expected — the notebook quarantines it. Read the quarantine table, fix the source file if it was a data error, re-run |
| Run_Gold_Aggregate | Silver tables missing (the previous stage never wrote them) | Re-run from Run_Silver_Clean, not from the start |
| Run_Incremental_Load | Watermark table missing or the batch date is wrong | Check the `batchDate` parameter on the run; the watermark table is created on the first run |
| Load_Warehouse | Managed identity has no permission on the Synapse pool, or the pool is paused | Grant the factory identity access (see `orchestration/README.md`); resume the pool in Synapse Studio |

## Weekly check (Monday, 10 minutes)

- **Costs:** Azure portal → Cost Management → look at the last 7 days.
  A normal week is a few dollars. If the Synapse pool was left running,
  it shows up immediately (about $1.20/hour, about $29/day) — pause it.
- **Cluster:** Databricks Compute — no cluster should be running. If
  one is, terminate it; the capstone uses job clusters, so nothing
  needs to stay up between runs.
- **Quarantine:** read the quarantine table. A pattern (same product,
  same error, every day) means the source data or the generator needs
  a fix, not a daily manual workaround.

## Pause / delete (end of the demo)

1. Stop the trigger (`trg_capstone_daily_0200utc`) in ADF.
2. Pause the Synapse dedicated pool (Synapse Studio → the pool → Pause).
   This is the single biggest cost saver — a running pool is about
   $1.20/hour, a paused pool is storage-only.
3. Terminate any running Databricks cluster.
4. To delete everything: delete the resource group(s) from Projects
   01, 02 and 05. The capstone adds nothing of its own that needs
   deleting except the Log Analytics workspace from `infra/` — it goes
   away with the resource group too.
