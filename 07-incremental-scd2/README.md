# Project 07 — Incremental Loads & SCD Type 2 Framework

Build a reusable incremental-load framework: a watermark control table,
a Slowly Changing Dimension Type 2 history for products and customers,
and an idempotent fact load — the pattern production data teams use
when a source delivers a snapshot every day and you cannot afford to
reload the whole warehouse.

The demo runs the framework twice on purpose. Batch 1 is the backfill
(50 products, 200 customers, 5,000 orders). Batch 2 is the change batch:
3 products change price or category, 5 customers move country and change
email, 3 products and 5 customers are brand new, 1 product and 1 customer
disappear, and 500 new orders arrive. After batch 2 you can see the
history: old versions closed, new versions current, deleted rows closed,
and the fact table at exactly 5,500 rows — no double-counting.

## What this project proves

- **Watermark incremental loads** — a `ctl.watermark` table holds one
  high-water mark per source table. The load only examines staged rows
  newer than the watermark, so each run does work proportional to what
  changed, not to the size of the source.
- **SCD Type 2 dimensions** — `effective_from` / `effective_to` /
  `is_current` versioning on `dim_product` and `dim_customer`, including
  the two cases beginners miss: detecting a row the source **deleted**
  (it simply stops appearing in the snapshot) and joining the fact to
  the dim version that was current **on the order date** (point-in-time).
- **Idempotent fact loads** — `order_id` is unique in the fact, and the
  whole load runs in one transaction. Re-running a batch changes nothing.
- **Auditability** — `ctl.load_audit` records one row per source table
  per run: rows staged, inserted, changed, deleted, skipped, and where
  the watermark moved. When a run looks wrong, the audit table is the
  first place to look.
- **Azure Data Factory** — Copy activities, datasets with parameters,
  a stored-procedure activity, and a scheduled trigger, all defined as
  JSON you can deploy.
- **Infrastructure as code** — everything deploys with Bicep, repeatable
  in any subscription.

## Architecture

```mermaid
flowchart LR
    GEN["data-generator\nPython script"] --> B1["Batch 1 snapshot\nlanding/2026-12-01/"]
    GEN --> SIM["Batch 2 snapshot\nsimulation/"]
    SIM --> SIMPL["ADF pl_simulate_source_changes\n'source system' delivers batch 2"]
    SIMPL --> B2["Batch 2 snapshot\nlanding/2026-12-03/"]
    B1 --> ADF["ADF pl_incremental_load"]
    B2 --> ADF
    ADF --> BRZ["ADLS Gen2\nbronze/ (Parquet)"]
    BRZ --> STG["Azure SQL\nstg_* tables"]
    STG --> PROC["Stored procedure\nusp_load_incremental"]
    PROC --> WM["ctl.watermark\n+ ctl.load_audit"]
    PROC --> DIM["Azure SQL\ndim_product, dim_customer\n(SCD Type 2)"]
    PROC --> FACT["Azure SQL\nfact_sales"]
    KV["Azure Key Vault\nSQL connection string"] -.-> ADF
    ADF -.->|"Managed Identity"| B1
    ADF -.->|"Managed Identity"| BRZ
```

**Data flow, step by step:**

1. The Python generator creates two batches. Batch 1 is the backfill;
   batch 2 is the same snapshot with deliberate changes (see above).
2. You upload batch 1 to `landing/2026-12-01/` and batch 2 to the
   `simulation/` container.
3. `pl_incremental_load` (batchDate = `2026-12-01`) copies landing CSVs
   → bronze Parquet → SQL staging tables, then calls
   `dbo.usp_load_incremental`. The watermark starts at 1900-01-01, so
   the first run loads everything.
4. `pl_simulate_source_changes` (batchDate = `2026-12-03`) plays the
   source system: it copies the batch 2 snapshot from `simulation/` into
   `landing/2026-12-03/`.
5. `pl_incremental_load` runs again (batchDate = `2026-12-03`). This
   time the watermark gates the work: only the changed and new rows touch
   the dimensions, only the 500 new orders touch the fact, and the deleted
   rows are closed from the full snapshot comparison.
6. The daily trigger repeats step 5 every morning with today's date.

## How the framework works

### The watermark

`ctl.watermark` has one row per source table (`products`, `customers`,
`orders`) with the highest `updated_at` the load has processed. Every
source file carries an `updated_at` column — the source system's
last-change timestamp for that row. The load procedure reads the
watermark, processes only staged rows with `updated_at` greater than it,
then advances the watermark to the newest `updated_at` it saw.

Two rules keep the watermark honest:

- **It only moves forward.** A batch with no new rows leaves it alone.
- **It moves only on success.** The whole load is one transaction; if
  anything fails, the transaction rolls back and the watermark does not
  move, so the next run retries the same batch cleanly.

### SCD Type 2 mechanics

A business key (`product_id`, `customer_id`) has many rows over time,
one per version. The current version has `is_current = 1` and
`effective_to = NULL`. When a tracked attribute changes:

- the old version is **closed**: `effective_to` = the day before the
  change, `is_current` = 0;
- a new version is **opened**: `effective_from` = the change date,
  `is_current` = 1.

Tracked attributes are the ones a change should be remembered for:
`product_name`, `category`, `unit_price` on products;
`first_name`, `last_name`, `email`, `country` on customers.
`signup_date` is not tracked — it never changes.

One detail matters for the backfill: a version that opens because its
key is seen for the first time is effective from the **beginning of
history** (`1900-01-01`) when it is the first load ever, and from the
batch date afterwards. The backfill's orders go back 90 days, so if the
first versions opened on the batch date, those older orders would find
no dim version valid on their order date and would be skipped as
orphans. Versions opened by a *change* always start on the batch date.

### Deletes

A deleted row has no new timestamp, so the watermark cannot see it.
Deletes are found the other way: the staging snapshot is **full** for
products and customers, so a current dim row whose business key is
absent from the snapshot has been dropped by the source. The load closes
it (`effective_to` = day before the batch, `is_current` = 0). This is
why the dimension files must be full snapshots, not deltas.

### Late-arriving rows

The orders file is a **delta** (only new orders), and the fact insert is
keyed on `order_id`, so a late order still loads even if its `order_date`
is weeks old. The dim join is point-in-time — the order joins the dim
version whose `effective_from`/`effective_to` window contains the order
date — so a late order lands on the price and customer version that were
true when the order was placed, not today's version.

### One honest limitation

The framework trusts `updated_at` as the change clock. A source that
backdates a correction (changes a row but stamps it with an old
`updated_at`) will be missed, because the watermark has already passed
that timestamp. If your source does that, drop the watermark filter on
the dimension steps and compare the full snapshot against the current
dim every run — the SCD2 logic itself does not change.

## Prerequisites

- An Azure subscription (a free account works; see costs below).
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli)
  installed and logged in (`az login`).
- [Bicep](https://learn.microsoft.com/azure/azure-resource-manager/bicep/install)
  — comes with recent Azure CLI versions (`az bicep install`).
- Python 3.10+ (standard library only — the generator has no dependencies).
- [Azure Data Studio](https://learn.microsoft.com/azure-data-studio/download)
  or SSMS to run the SQL scripts.
- About 45 minutes (two demo runs).

## Project layout

```text
07-incremental-scd2/
├── README.md                 # this file
├── .gitignore
├── proof/
│   └── README.md             # live-run proof lands here (screenshots + video)
├── infra/
│   ├── main.bicep            # wires the modules together
│   ├── main.parameters.json  # non-secret parameters (edit the values)
│   └── modules/
│       ├── storage.bicep     # ADLS Gen2 account + landing/bronze/simulation
│       ├── keyvault.bicep    # Key Vault + SQL connection-string secret
│       ├── sql.bicep         # Azure SQL logical server + database (Basic)
│       └── datafactory.bicep # Data Factory + managed identity
├── adf/
│   ├── README.md             # CLI deployment of the ADF JSON (Option B)
│   ├── linkedServices/       # ls_adls2, ls_azuresql, ls_keyvault
│   ├── datasets/             # landing (batchDate param), bronze, staging,
│   │                         # simulation (source of the change batch)
│   ├── pipelines/
│   │   ├── pl_incremental_load.json          # the master pipeline
│   │   └── pl_simulate_source_changes.json   # delivers the next snapshot
│   └── triggers/
│       └── trg_daily_0200utc.json
├── sql/
│   ├── 00-control-tables.sql # ctl.watermark + ctl.load_audit
│   ├── 01-schema.sql         # staging + SCD Type 2 dims + fact
│   ├── 02-load-incremental.sql # dbo.usp_load_incremental
│   └── 03-verify.sql         # row counts + history checks
└── data-generator/
    └── generate_data.py      # batch 1 (backfill) and batch 2 (changes)
```

## Step 1 — Deploy the infrastructure

1. Open a terminal in this project folder.
2. Edit `infra/main.parameters.json` and set:
   - `environment`: `dev` (or any short lowercase name).
   - `location`: your region, e.g. `eastus`.
   - `sqlAdminLogin`: e.g. `sqladmin` (keep the default unless you have a reason).
   - Do **not** put the SQL password in this file.
3. Create a resource group (replace `rg-incremental-dev` if you like):

```bash
az group create --name rg-incremental-dev --location eastus
```

4. Deploy. You will be prompted for the SQL admin password — type it in the
   terminal; it is never written to a file:

```bash
az deployment group create \
  --resource-group rg-incremental-dev \
  --template-file infra/main.bicep \
  --parameters infra/main.parameters.json \
  --parameters sqlAdminPassword='<a-strong-password>'
```

   Use a password with at least 12 characters, upper/lowercase, a digit,
   and a symbol. Note the deployment outputs: you need the storage account
   name, Data Factory name, SQL server name, and Key Vault name next.

## Step 2 — Create the SQL objects

In Azure Data Studio or SSMS, connect to the `incrementaldw` database
and run, in order:

1. `sql/00-control-tables.sql` — watermark + audit tables (seeded with
   the 1900-01-01 watermark, meaning "nothing processed yet").
2. `sql/01-schema.sql` — staging tables, SCD Type 2 dimensions, fact.
3. `sql/02-load-incremental.sql` — the `usp_load_incremental` procedure.

All three are safe to re-run.

## Step 3 — Generate the data and upload batch 1

```bash
cd data-generator
python3 generate_data.py --batch 1 --out ./output
python3 generate_data.py --batch 2 --out ./output
```

This creates `output/2026-12-01/` (backfill) and `output/2026-12-03/`
(change batch, with a `CHANGES.txt` listing exactly what changed).

Upload batch 1 to the lake, into its dated folder:

```bash
STORAGE=<storageAccountName>   # from the Bicep outputs
az storage blob upload-batch \
  --account-name $STORAGE --auth-mode login \
  --destination landing --destination-path 2026-12-01 \
  --source ./output/2026-12-01
```

Upload batch 2 to the `simulation` container (flat, no dated folder —
the simulation pipeline adds the date when it delivers it):

```bash
az storage blob upload-batch \
  --account-name $STORAGE --auth-mode login \
  --destination simulation \
  --source ./output/2026-12-03 \
  --pattern "*.csv"
```

(If the `az storage` commands complain about permissions, upload the
same files from the Azure portal: Storage account → Containers →
`landing` / `simulation` → Upload. Your account needs Storage Blob Data
Contributor on the storage account, or use `--account-key`.)

## Step 4 — Deploy the ADF definitions

**Option A — ADF Studio (portal).** Open the Data Factory in the Azure
portal → Launch Studio. For each linked service, dataset, and pipeline
in `adf/`, create the object and paste the matching JSON into the code
view (`{}` button). Start with the three linked services, then the
datasets, then the two pipelines, then the trigger.

**Option B — Azure CLI.** Follow `adf/README.md` (replace the
`<storage-account-name>` and `<key-vault-name>` placeholders, then run
the `az resource create` loops). This is the repeatable option.

Either way, do **not** start the trigger yet.

## Step 5 — Run batch 1 (the backfill) and verify

Trigger a manual run of `pl_incremental_load` with parameter
`batchDate = 2026-12-01` (portal: pipeline → Trigger now → New →
`2026-12-01`; CLI: see `adf/README.md`, Step 3). Wait for it to go
green, then run `sql/03-verify.sql`. You should see:

| Check | Expected after batch 1 |
|---|---|
| Watermarks | all three = `2026-12-01 08:00:00` |
| Audit rows | products `rows_new = 50`, customers `rows_new = 200`, orders `rows_new = 5000`, everything else 0 |
| Dimensions | 50 current products, 0 history; 200 current customers, 0 history |
| Fact | 5,000 orders |

## Step 6 — Deliver batch 2 and run it (the change batch)

1. Run `pl_simulate_source_changes` with `batchDate = 2026-12-03`.
   Check in the portal that `landing/2026-12-03/` now holds the three
   batch 2 CSVs — the "source system" has delivered the new snapshot.
2. Run `pl_incremental_load` with `batchDate = 2026-12-03`.
3. Run `sql/03-verify.sql` again. You should see:

| Check | Expected after batch 2 |
|---|---|
| Watermarks | all three = `2026-12-03 08:00:00` |
| Audit, products | `rows_new = 6` (3 changed + 3 new), `rows_changed = 3`, `rows_deleted = 1` |
| Audit, customers | `rows_new = 10` (5 changed + 5 new), `rows_changed = 5`, `rows_deleted = 1` |
| Audit, orders | `rows_new = 500`, `rows_skipped = 0` |
| Dimensions | 52 current products, 4 history rows; 204 current customers, 6 history rows |
| Fact | 5,500 orders |
| Product 5 | two versions: old price closed 2026-12-02, new price current from 2026-12-03 |
| Product 9, customer 8 | one closed row each — deleted, not lost |

## Step 7 — Prove the fact is idempotent

Run `pl_incremental_load` a second time with `batchDate = 2026-12-03`.
The pipeline goes green, the audit table gains a run with
`rows_new = 0` everywhere, and the fact is still exactly 5,500 rows.
That is the point of the watermark + the unique `order_id`: re-running a
batch is a no-op, never a double-count.

## Step 8 — Start the daily trigger (optional)

In ADF Studio, start `trg_daily_0200utc`. From tomorrow it runs
`pl_incremental_load` every day at 02:00 UTC with that day's date as
`batchDate`. In production the source system would drop a new snapshot
into `landing/<today>/` before 02:00; in this demo the trigger will
simply find no new batch and load nothing (watermark unchanged, audit
row with zeros) until you deliver another snapshot.

## Cost notes (approximate, East US, pay-as-you-go)

| Resource | Tier | ~Cost |
|---|---|---|
| Azure SQL Database | Basic (5 DTU) | ~$5 / month |
| Data Factory | Consumption | pennies per run ($1 per 1,000 activity runs) |
| Storage account (ADLS Gen2) | Standard, hot | < $1 / month for this data volume |
| Key Vault | Standard | < $1 / month |
| **Total** | | **~$6–8 / month while the resources exist** |

A single demo run (deploy, run both batches, capture the proof, delete
the resource group) costs about **$1–2**. The database is the only
standing cost; delete the resource group when you are done and the
billing stops.

## Troubleshooting

- **Copy activity fails with "file not found"**: the `batchDate`
  parameter must match the folder you uploaded. Batch 1 lives in
  `landing/2026-12-01/`; if you run the pipeline with a different
  `batchDate`, there is nothing to copy.
- **Stored procedure fails with a foreign key error**: the fact insert
  joins dims point-in-time. An order whose product or customer has no
  dim version valid on the order date is skipped and counted in
  `rows_skipped` — check `ctl.load_audit` before assuming a failure.
- **Second run of the same batch changes the numbers**: it should not.
  If the fact count grows, check that `stg_orders` was TRUNCATEd by the
  Copy pre-copy script — a stale staging table re-inserts old orders
  (the unique `order_id` should still block them; if it does not, the
  fact table was created without the unique constraint).
- **Watermark stuck at 1900-01-01**: the procedure never ran or rolled
  back. Check the pipeline run's Stored Procedure activity error and
  the audit table — a failed run writes no audit row.
- **A changed row did not open a new version**: its `updated_at` must be
  newer than the watermark. Rows the source stamps with an old
  `updated_at` are invisible to the framework (see "One honest
  limitation" above).

## Cleanup

Delete the resource group to stop all billing:

```bash
az group delete --name rg-incremental-dev --yes --no-wait
```

## What I did not test

No Azure subscription was available when this project was built, so
nothing here has run in a live Azure environment yet: the Bicep compiles
clean, the JSON parses, the generator runs both batches, and the SQL was
reviewed line by line — but the first real run is the reader's Step 5.
The live-run proof (screenshots + walkthrough video) lands in `proof/`
after that run. If a step fails in Azure, that is a bug in this guide:
note the step and the error.
