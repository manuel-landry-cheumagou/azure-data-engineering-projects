# Orchestration — the capstone master pipeline

`pl_capstone_daily` is the one pipeline that runs the whole platform, in
order, every day at 02:00 UTC:

1. **Run_Retail_ETL** — calls Project 01's `pl_retail_sales_daily`
   (landing CSVs → bronze Parquet → Azure SQL staging/gold).
2. **Run_Bronze_Ingest** — Project 02 notebook 01 (landing → Bronze Delta).
3. **Run_Silver_Clean** — Project 02 notebook 02 (Bronze → Silver + quarantine).
4. **Run_Gold_Aggregate** — Project 02 notebook 03 (Silver → Gold star schema).
5. **Run_Incremental_Load** — Project 02 notebook 04 (watermark load + refresh).
6. **Load_Warehouse** — Project 05 `dbo.usp_load_warehouse` in the Synapse
   dedicated pool (lake → warehouse star schema).

Each stage depends on the previous one succeeding, so a failure stops the
chain. If any stage fails, the `Fail_Capstone_Run` activity fires and the
pipeline ends with the error code `CapstoneStageFailed` — see
`runbook.md` for what to do next.

## Before the first run — three things to create

The master pipeline lives in the **same Data Factory as Project 01** — it
calls `pl_retail_sales_daily` by name, so it only works in that factory.
Import `pl_capstone_daily.json` into that factory (Author → Pipelines →
⋯ → Import from pipeline JSON, or deploy it with the Azure CLI the same
way Project 01's `adf/README.md` shows).

Then create these two linked services in the same factory. The pipeline
references them by name, so the names must match exactly:

### 1. `ls_databricks` — Azure Databricks linked service

- Type: Azure Databricks.
- Workspace URL: the Databricks workspace from Project 02
  (`https://<workspace-id>.azuredatabricks.net` — copy it from the
  workspace's Overview page in the Azure portal).
- Authentication: **Access token**. Generate a personal access token in
  the Databricks workspace (User Settings → Developer → Access tokens)
  and paste it into the linked service — or store it in Key Vault and
  reference the secret, which is the better option (same Key Vault
  pattern as Projects 01 and 02).
- Cluster: select **New job cluster** and use the same single-node
  Standard_DS3_v2, runtime 14.3 LTS as Project 02. The notebook
  activities run on a job cluster, so the interactive cluster from
  Project 02 does not need to be running.

### 2. `ls_synapse` — Azure Synapse Analytics linked service

- Type: Azure Synapse Analytics.
- Workspace: the Synapse workspace from Project 05.
- Authentication: **Managed identity** (the factory's system-assigned
  managed identity). Grant that identity the `Synapse SQL Administrator`
  role — or at minimum `db_owner` on the dedicated pool — in Synapse
  Studio (Manage → Access control). Without the grant, the
  `Load_Warehouse` activity fails with a login error.

### 3. Notebook paths

The notebook activities call these paths in the Databricks workspace:

- `/Shared/retail/01_bronze_ingest`
- `/Shared/retail/02_silver_clean`
- `/Shared/retail/03_gold_aggregate`
- `/Shared/retail/04_incremental_load`

That is where Project 02's README tells you to import the notebooks.
If you imported them somewhere else, edit the `notebookPath` of each
activity in `pl_capstone_daily.json` to match — the names must match
exactly, including case.

## Pipeline parameters

| Parameter | What it is | Default |
|---|---|---|
| `storageAccount` | ADLS Gen2 storage account name, passed to every notebook as the `storage_account` widget | (empty — set it at run time or in the trigger) |
| `batchDate` | Landing batch date (`yyyy-MM-dd`) the notebooks read | (empty — notebooks use the latest batch) |

The trigger `trg_capstone_daily_0200utc.json` passes both as empty
strings. Set `storageAccount` in the trigger's pipeline parameters
before you start it — the notebooks cannot run without it.

## Trigger — read this before you start it

`trg_capstone_daily_0200utc.json` starts the master pipeline at 02:00
UTC every day. It is imported in the **Stopped** state on purpose.
Before you start it:

1. **Stop Project 01's standalone trigger** (`trg_daily_0200utc`) in
   the same factory. Otherwise `pl_retail_sales_daily` runs twice a
   day — once on its own, once inside the capstone — and the bronze
   copy runs twice for the same batch.
2. Set the `storageAccount` parameter on the trigger.
3. Run the pipeline once by hand first (Debug → Trigger now, or
   "Trigger now" from the pipeline list) and watch it in Monitor. Only
   start the daily trigger after a clean manual run.
