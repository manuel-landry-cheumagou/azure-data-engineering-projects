# 10 — Capstone: full modern data platform

The capstone wires Projects 01, 02 and 05 into one platform and puts a
report and monitoring on top. Nothing here is a new data pipeline — it
is the orchestration, the reporting layer, and the operations around
the pipelines that already exist:

- **Ingest** — Project 01 (ADF): landing CSVs → bronze Parquet → Azure SQL.
- **Lakehouse** — Project 02 (Databricks): Bronze → Silver → Gold, plus
  the incremental load.
- **Warehouse** — Project 05 (Synapse): lake → dedicated SQL pool star
  schema, plus serverless views.
- **This project adds** — one ADF master pipeline that runs all of it in
  order every day, reporting views on the warehouse, a Power BI report
  spec, post-load quality checks, ADF logs in Log Analytics with a
  failure alert, and a runbook for the daily operation.

## What it proves

That you can run a platform, not just build a pipeline: one scheduled
run end to end, one place to look when it fails (the runbook), one
report the business reads, and proof that the numbers reconcile at
every layer. A recruiter reading this project sees the whole stack
working together — ADF, Databricks, Synapse, Power BI — instead of
three separate demos.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        CSV[Synthetic retail CSVs<br/>products, customers, orders]
    end
    subgraph Ingest["Project 01 — ADF"]
        ADF[pl_retail_sales_daily<br/>landing → bronze → SQL]
    end
    subgraph Lakehouse["Project 02 — Databricks"]
        BRZ[Bronze Delta]
        SLV[Silver Delta<br/>+ quarantine]
        GLD[Gold star schema]
        BRZ --> SLV --> GLD
    end
    subgraph Warehouse["Project 05 — Synapse"]
        DW[(Dedicated pool retaildw<br/>fact_sales + dims)]
        SRV[Serverless views]
    end
    subgraph Capstone["Project 10 — this project"]
        MASTER[pl_capstone_daily<br/>master pipeline]
        VIEWS[rpt views]
        PBI[Power BI report]
        MON[Quality checks<br/>+ Log Analytics]
    end
    CSV --> ADF
    ADF --> BRZ
    GLD --> DW
    DW --> VIEWS --> PBI
    MASTER -.-> ADF
    MASTER -.-> BRZ
    MASTER -.-> SLV
    MASTER -.-> GLD
    MASTER -.-> DW
    MON -.-> DW
    MON -.-> MASTER
```

The dotted lines are the point of this project: the master pipeline
triggers the earlier stages instead of each one running on its own
schedule, and the monitoring watches the master pipeline and the
warehouse instead of each stage separately.

Project 04 (Event Hubs streaming) is an optional extension: its
streaming notebooks write to the same Bronze/Silver/Gold layers, so a
live event feed can run alongside the daily batch. It is not required
for the capstone — the batch path above is the complete platform.

## Prerequisites

- Projects **01, 02 and 05 deployed and working** — each one run at
  least once by hand, with its own verify script passing. Do not start
  the capstone on top of a project that has never run.
- The same Azure subscription and resource groups as those projects.
  The capstone adds one Log Analytics workspace and one alert — see
  `infra/` — everything else already exists.
- A Power BI account (Pro, or the free Fabric trial) for the report in
  `powerbi/report-spec.md`.
- **About Projects 08 and 09:** the quality checks in `monitoring/`
  follow the pattern Project 08 (data quality & observability) will
  standardize, and the CI/CD deployment of the capstone will follow
  Project 09 when it lands. Both are still planned, so this project
  ships the checks and the manual deploy steps itself instead of
  waiting for them — when 08 and 09 land, the checks move into 08's
  framework and the deploy moves into 09's pipeline, and this README
  will say so.

## Step-by-step guide

### Step 1 — Deploy Projects 01, 02 and 05 (if not done yet)

Follow each project's README in order: **01 → 02 → 05**. Run each
one by hand once and confirm its verify script passes. The capstone
assumes:

- Project 01's factory, pipeline `pl_retail_sales_daily`, and trigger
  exist.
- Project 02's notebooks are imported in Databricks at
  `/Shared/retail/01_bronze_ingest` … `04_incremental_load`, and the
  lakehouse database is `retail_lakehouse`.
- Project 05's dedicated pool `retaildw` holds `dbo.fact_sales` and
  the three dims, loaded by `dbo.usp_load_warehouse`.

### Step 2 — Deploy the capstone infrastructure

The capstone adds a Log Analytics workspace, ADF diagnostic settings,
and a failure alert. It does not redeploy anything from 01, 02 or 05.

1. Edit `infra/main.parameters.json` and set `environment`, `location`
   (default `eastus`), and `dataFactoryName` — the exact name of the
   Project 01 factory.
2. Create a resource group (or reuse the Project 01 one):
   `az group create --name rg-capstone-dev --location eastus`
3. Deploy. `alertEmail` is passed on the CLI only — it is never
   written in the parameters file:
   `az deployment group create --resource-group rg-capstone-dev --template-file infra/main.bicep --parameters @infra/main.parameters.json alertEmail=<your email>`

### Step 3 — Import the master pipeline and its trigger

1. In the Project 01 Data Factory (Author → Pipelines), import
   `orchestration/pl_capstone_daily.json`. See
   `orchestration/README.md` for the two linked services it needs
   (`ls_databricks`, `ls_synapse`) and the notebook paths it calls.
2. Import `orchestration/trg_capstone_daily_0200utc.json`. It arrives
   **Stopped** — do not start it yet.
3. **Stop Project 01's standalone trigger** (`trg_daily_0200utc`).
   Otherwise the Project 01 pipeline runs twice a day.
4. Set the `storageAccount` parameter on the capstone trigger.

### Step 4 — Create the reporting views

In Synapse Studio, run `sql/00-reporting-views.sql` in the dedicated
pool (`retaildw`). It creates the `rpt` schema and the three views
(`vw_sales_daily`, `vw_sales_by_category`, `vw_customer_value`).

### Step 5 — Run the master pipeline by hand, once

In ADF, trigger `pl_capstone_daily` manually (Trigger now), set the
`storageAccount` parameter, and watch it in Monitor. Expected: all six
stages green in roughly 20–30 minutes. If a stage fails, follow
`orchestration/runbook.md` ("When a stage fails") — do not just
re-run blind.

Then run `sql/01-verify-capstone.sql` in the dedicated pool. All four
reconciliation checks should show `diff = 0`.

### Step 6 — Build the Power BI report

Follow `powerbi/report-spec.md` in Power BI Desktop: connect to the
dedicated pool, import the three `rpt` views, create the DAX measures,
build the three pages. Publish it and set a scheduled refresh for
02:30 UTC (after the pipeline finishes).

### Step 7 — Turn on the monitoring

1. In Log Analytics, paste the queries from
   `monitoring/platform-dashboard.kql` and save them as a workbook.
   Log rows appear after the first pipeline run — the dashboard is
   empty until then, which is normal.
2. Run `monitoring/quality-checks.sql` in the dedicated pool after the
   first successful load. All five checks should say PASS. (Check 6,
   the quarantine count, runs in the lakehouse, not the warehouse —
   the file says how.)
3. Start the daily trigger. From here on, the platform runs itself
   and the runbook is the morning routine.

## Verify it worked

After the first full run, these must all be true:

| Check | Where | Expected |
|---|---|---|
| Master pipeline run | ADF Monitor | Succeeded, 6/6 stages green |
| Reconciliation | `sql/01-verify-capstone.sql` | All four `diff = 0` |
| Quality checks | `monitoring/quality-checks.sql` | All five PASS |
| Reporting views | `SELECT COUNT(*) FROM rpt.vw_sales_daily` | > 0 rows |
| Power BI | Overview page | Latest date is yesterday; revenue moved since the last run |

If any of these is off, the step to re-check is named in the comment
above that check — start there, not at the beginning.

## Cost notes (approximate, East US, pay-as-you-go)

The capstone itself adds almost nothing: a Log Analytics workspace
(about $2.30/GB ingested — the ADF logs for this demo are a few MB a
month, well under $1) and one alert rule (about $0.10 per alert
evaluation month, effectively $0 at this volume). The cost is the
platform underneath it, which is the sum of Projects 01, 02 and 05 —
see `../COSTS.md` for the full table. Short version:

| What runs | ~Cost per demo run | ~Cost left running / month |
|---|---|---|
| Capstone additions (Log Analytics + alert) | < $1 | < $1 |
| Whole platform (01 + 02 + 05 + capstone) | ~$10–15 | ~$20–25 with everything paused except the Azure SQL database and Power BI Pro |

The two expensive mistakes are the same as in Project 05: a Synapse
pool left running (about $1.20/hour, about $876/month) and a Databricks
cluster left running (about $1.10/hour). The runbook's weekly check
exists to catch both.

## Data generator

No new generator in this project. The capstone runs on the same
synthetic retail data as everything else — generate it with Project
02's generator
(`../02-databricks-medallion-lakehouse/data-generator/generate_data.py`),
batch 1 for the backfill and batch 2 (`--id-offset 100000`) for the
incremental demo. The `--id-offset` matters: without it, batch 2 order
IDs collide with batch 1 and the idempotent loads silently skip them.

## Troubleshooting

- **Master pipeline fails at `Run_Bronze_Ingest` with a Databricks
  error:** the linked service `ls_databricks` is missing, the access
  token expired, or the workspace is out of trial DBUs. Check the
  linked service first (Test connection), then the token.
- **`Load_Warehouse` fails with a login error:** the factory's managed
  identity has no permission on the Synapse pool. Grant it in Synapse
  Studio (see `orchestration/README.md`).
- **Trigger fires but nothing runs:** the trigger is still Stopped, or
  the `storageAccount` parameter is empty. Both are set in the trigger
  definition — check them before re-importing anything.
- **Power BI refresh fails:** the dataset refresh runs before the
  pipeline finished. Check the refresh time against the pipeline's end
  time in ADF Monitor, and move the refresh later if the pipeline
  regularly overruns 02:30 UTC.
- **Alert never fires:** the alert queries `ADFActivityRun` in Log
  Analytics. If diagnostic settings were deployed after the last run,
  there are no log rows yet — run the pipeline once and wait a few
  minutes for the logs to land.

## Cleanup

1. Stop the trigger (`trg_capstone_daily_0200utc`) in ADF.
2. Pause the Synapse dedicated pool (Synapse Studio → the pool →
   Pause). This is the single biggest cost saver.
3. Terminate any running Databricks cluster.
4. To delete everything: delete the resource group(s) from Projects
   01, 02 and 05, plus the capstone resource group. The Log Analytics
   workspace goes away with its resource group.

## What I did not test

No Azure subscription was available on this machine, so **nothing in
this project has run against real Azure services** — the Bicep
compiles, the JSON parses, the SQL was reviewed against the Project 05
schema, and the DAX was checked by hand, but the first real run is
Step 5 above. The live-run proof (screenshots + walkthrough video)
lands in `proof/` after that run. If a step fails on the first real
run, that is a bug in this guide — fix the guide, do not work around
it silently.
