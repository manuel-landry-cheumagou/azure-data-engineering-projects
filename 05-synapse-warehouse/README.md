# Project 05 — Synapse Analytics Warehouse

Build a data warehouse on Azure Synapse: a dedicated SQL pool holding a
star schema, fed from the lakehouse you built in Projects 01–02, plus
serverless SQL views that query the lake directly — no warehouse needed.
Same retail sales flow, now with the warehouse patterns employers ask
about: distributions, columnstore, external tables, and COPY INTO.

## What this project proves

- **Dedicated SQL pool** — a real warehouse: star schema, hash and
  replicated distributions chosen deliberately, clustered columnstore
  on the fact, and a load stored procedure.
- **Distributions, explained** — the fact is `HASH(product_key)` so
  fact-to-dim joins stay local; small dims are `REPLICATE` so joins
  never shuffle; staging is `ROUND_ROBIN` + `HEAP` for the fastest
  bulk load. Each choice is commented in the DDL.
- **Lake → warehouse, two ways** — external tables over the Bronze and
  Silver Parquet folders (a live window onto the lake) and COPY INTO
  from the landing CSVs (the bootstrap for readers who have not run
  Project 02).
- **Serverless SQL pool** — OPENROWSET views over the lake: raw Bronze,
  clean Silver, and a reporting view — plus a dedicated-pool view that
  joins warehouse dims to the lake through the external tables.
- **Synapse the hard way, on purpose** — MERGE does not exist in
  dedicated pools, constraints are NOT ENFORCED, and IDENTITY keys are
  per-distribution. The load proc works around all three honestly
  (UPDATE + INSERT, anti-join idempotency, deterministic surrogate
  keys), and every workaround is commented so you can explain it in an
  interview.
- **Managed identity auth** — external tables and COPY INTO read the
  lake as the workspace's managed identity. No storage key appears in
  any SQL file.
- **Infrastructure as code** — Synapse workspace, dedicated SQL pool,
  ADLS Gen2, and Key Vault all deploy with Bicep. The SQL admin
  password is passed at deploy time only.

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic CSVs\n(Project 02 generator)"] --> LAND["ADLS Gen2\nlanding/"]
    LAND --> COPY["COPY INTO\n(staging, bootstrap)"]
    BRZ["ADLS Gen2\nbronze/ (Parquet)"] --> EXT["External tables\next.* (dedicated pool)"]
    SLV["ADLS Gen2\nsilver/ (Parquet)"] --> EXT
    EXT --> STG["stg.* tables\n(dedicated pool)"]
    COPY --> STG
    STG --> PROC["usp_load_warehouse\n(SCD Type 1 dims,\nidempotent fact)"]
    PROC --> DIM["dim_product\n dim_customer\n dim_date (REPLICATE)"]
    PROC --> FACT["fact_sales\nHASH(product_key)\ncolumnstore"]
    BRZ -.-> SRV["Serverless SQL pool\nOPENROWSET views"]
    SLV -.-> SRV
    DIM -.-> RPT["vw_reporting_sales_lake\n(dedicated pool:\nwarehouse dims × lake)"]
    EXT -.-> RPT
    KV["Key Vault\nadls key +\nSQL admin password"] -.-> EXT
```

**Data flow, step by step:**

1. The Project 02 generator creates three synthetic CSVs per batch.
   Upload a batch to the `landing` container (or, if you already ran
   Project 02, Bronze and Silver Parquet already exist — skip the
   upload and the COPY INTO bootstrap).
2. **External tables** (`ext.*`) point at the Bronze and Silver
   Parquet folders. A folder LOCATION is read recursively, so Bronze's
   `_batch_date=...` partitions are all included, and the Delta
   `_delta_log/*.json` files are ignored because the file format is
   Parquet.
3. **Staging** is loaded from the external tables — dims from Bronze
   (Silver dims live in the Databricks Hive metastore, not in a lake
   folder), orders from Silver `orders_clean`, already validated and
   deduplicated. If you have no Silver data, COPY INTO loads staging
   straight from the landing CSVs instead.
4. **`usp_load_warehouse`** backfills `dim_date` from the staging date
   range, MERGEs the dims the Synapse way (UPDATE changed rows, INSERT
   new rows — MERGE is not supported in dedicated pools), then inserts
   the fact with an anti-join on `order_id`, so re-running the proc
   inserts zero duplicate rows. Orphan orders (product or customer
   missing from the dims) are counted and skipped, not loaded with a
   bad key.
5. **Serverless views** (`lake.vw_*`) query the same lake folders
   directly with OPENROWSET — no warehouse, no load, pay only for what
   you scan. The reporting view joins Silver orders to Bronze dims on
   the lake; compare its numbers with the warehouse fact in
   `04-verify.sql` — they must agree.
6. **The hybrid view** (`dbo.vw_reporting_sales_lake`, in the dedicated
   pool) joins the warehouse dims to the lake through the external
   tables — curated dims in the warehouse, raw detail still in the
   lake, one query across both.

## Prerequisites

- An Azure subscription (a free account works; see costs below).
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli)
  installed and logged in (`az login`).
- [Bicep](https://learn.microsoft.com/azure/azure-resource-manager/bicep/install)
  — comes with recent Azure CLI versions (`az bicep install`).
- The data generator from Project 02
  (`../02-databricks-medallion-lakehouse/data-generator/generate_data.py`)
  — this project reuses it instead of duplicating it. Same catalog,
  same customers, same orders, with `--id-offset` so batches never
  collide.
- Synapse Studio access (the workspace URL is a deployment output).
  All SQL in this project runs in Synapse Studio — no local SQL client
  needed.

## Step 1 — Deploy the infrastructure

```bash
az group create --name rg-synapse-dev --location eastus

az deployment group create --resource-group rg-synapse-dev \
  --template-file infra/main.bicep \
  --parameters infra/main.parameters.json \
  --parameters sqlAdminPassword='<choose a strong password>'
```

The password is passed on the command line only — it is not in any
file. It is also stored in Key Vault as the `sql-admin-password`
secret, so you can retrieve it later if you forget it.

Save the deployment outputs — you need them in the next steps:

| Output | Used for |
|---|---|
| `storageAccountName` | The `<storage-account>` placeholder in the SQL files |
| `storageAccountId` | The `--scope` in the role assignments below |
| `synapseWorkspacePrincipalId` | The managed identity to grant lake access |
| `synapseWorkspaceUrl` | Open Synapse Studio |

## Step 2 — Grant lake access (managed identity + yourself)

The workspace's managed identity reads the lake for the external
tables and COPY INTO. Your own account reads the lake for the
serverless views (serverless uses your Azure AD identity).

```bash
# Workspace managed identity — replace the IDs with the outputs above.
az role assignment create \
  --role "Storage Blob Data Reader" \
  --assignee <synapseWorkspacePrincipalId> \
  --scope <storageAccountId>

# Yourself (serverless passthrough) — use your own object ID:
# az ad signed-in-user show --query id -o tsv
az role assignment create \
  --role "Storage Blob Data Reader" \
  --assignee <your-object-id> \
  --scope <storageAccountId>
```

Role assignments can take a few minutes to propagate. If an external
table query fails with an authorization error, wait five minutes and
try again before changing anything.

## Step 3 — Get data into the lake

**If you already ran Project 02:** Bronze and Silver Parquet already
exist in this storage account's `bronze/` and `silver/` containers
(they are the same folders — the projects share one lake layout).
Skip to Step 4.

**Otherwise:** generate one batch and upload it to `landing/`:

```bash
python3 ../02-databricks-medallion-lakehouse/data-generator/generate_data.py \
  --orders 5000 --out ./output

az storage blob upload-batch \
  --account-name <storage-account> \
  --destination landing \
  --source ./output/2026-12-02 \
  --auth-mode key \
  --account-key <get it from Key Vault, secret adls-account-key>
```

You will use the COPY INTO bootstrap in Step 5 instead of the
external-table staging load.

## Step 4 — Create the schema

Open Synapse Studio (the `synapseWorkspaceUrl` output) → Develop →
New SQL script → connect to the **dedicated SQL pool `retaildw`**.
Run `sql/00-create-schema.sql`.

## Step 5 — External tables + load staging

Still in the dedicated pool, replace `<storage-account>` with your
account name and run `sql/01-external-tables.sql`.

- **Normal path (Project 02 data exists):** the script creates the
  credential, data sources, file format, and the five `ext.*` tables,
  then TRUNCATEs staging and loads it from the external tables.
- **Bootstrap path (no Silver data):** run the COPY INTO block at the
  bottom of the file instead of the staging-load block. It loads
  staging straight from the landing CSVs (`landing/*/products.csv`
  and friends — the `*` loads every dated batch folder).

Sanity check before moving on:

```sql
SELECT COUNT(*) FROM ext.bronze_products;   -- expect 50
SELECT COUNT(*) FROM ext.silver_orders;     -- expect 5000 (lake path)
SELECT COUNT(*) FROM stg.stg_orders;        -- expect 5000
```

If the external-table counts are 0, the lake folders are empty or the
managed identity cannot read them — re-check Step 2.

## Step 6 — Load the warehouse and verify

In the dedicated pool, run `sql/02-load-warehouse.sql`. It creates
`dbo.usp_load_warehouse` and runs it once. Then run
`sql/04-verify.sql` and compare with the expected results in its
comments:

- `dim_product` 50, `dim_customer` 200, `fact_sales` 5,000.
- Zero orders in staging but not in the fact; staging revenue equals
  fact revenue.
- Lake Silver count equals warehouse fact count; quarantine count 0.

Re-run `EXEC dbo.usp_load_warehouse;` — it must insert zero new fact
rows. That is the idempotency check.

## Step 7 — Serverless views

In Synapse Studio, switch to the **Built-in serverless SQL pool**,
replace `<storage-account>`, and run `sql/03-serverless-views.sql`.
Then query the views:

```sql
SELECT COUNT(*) FROM lake.vw_silver_orders_clean;   -- expect 5000
SELECT TOP (5) product_name, total_revenue
FROM lake.vw_reporting_sales
ORDER BY total_revenue DESC;
```

The lake numbers must match the warehouse numbers from Step 6. The
dedicated-pool block at the bottom of the file (commented out) creates
`dbo.vw_reporting_sales_lake` — run it in the **dedicated** pool to
see the hybrid warehouse-dims × lake query.

## Step 8 — Pause the pool (do not skip this)

A dedicated SQL pool bills compute **by the hour while it runs** —
DW100c is about $1.20/hour, roughly $870/month if you never pause
it. When you are done for the day:

```bash
az synapse sql pool pause --name retaildw \
  --workspace-name <synapse-workspace> \
  --resource-group rg-synapse-dev
```

Paused, the pool bills only its storage (pennies for this data).
Resume it the same way with `az synapse sql pool resume` before your
next session.

## Costs

| Resource | While running | Paused / stopped |
|---|---|---|
| Dedicated SQL pool DW100c | ~$1.20/hour | storage only (~$0.10–$0.20/month for this data) |
| ADLS Gen2 storage | ~$0.02/GB/month | same |
| Key Vault | ~$0.03 per 10,000 operations | same |
| Serverless SQL pool | pay per TB scanned (first 10 TB/month free on most offers; this demo scans MB) | $0 |

One demo session (deploy, load, verify, pause) costs a few dollars.
Leaving the pool running for a month costs roughly $870 — pause it.

## Synapse differences worth knowing

These are the dedicated-pool facts this project is built around. They
come up in interviews, and each one is visible in the code:

- **No MERGE.** Dedicated SQL pools do not support the MERGE
  statement. SCD Type 1 loads are UPDATE (changed rows) + INSERT (new
  rows) — see `02-load-warehouse.sql`.
- **Constraints are NOT ENFORCED.** PRIMARY KEY, UNIQUE, and FOREIGN
  KEY are metadata for the optimizer, not rules the engine checks.
  Uniqueness is the load logic's job (anti-join on `order_id`).
- **IDENTITY is per-distribution.** IDENTITY values are generated
  independently on each distribution, not as one global sequence.
  Surrogate keys here are deterministic `ROW_NUMBER()` values over
  the business key, so the same product always gets the same key.
- **Distributions are a design decision, not a default.** HASH the
  fact on its most-joined key, REPLICATE small dims, ROUND_ROBIN
  staging. Wrong distribution = data shuffling on every join.
- **Serverless and dedicated are different engines.** Serverless
  queries the lake with OPENROWSET and cannot see dedicated-pool
  tables; dedicated can see the lake through external tables. The
  hybrid view in `03-serverless-views.sql` only works in the dedicated
  pool — on purpose.

## Troubleshooting

- **"Authorization failed" on an external table or COPY INTO.**
  The managed identity lacks Storage Blob Data Reader, or the role
  assignment has not propagated yet. Re-run Step 2 and wait five
  minutes.
- **External table returns 0 rows.** Either the lake folder is empty
  (run Project 02 first, or use the COPY INTO bootstrap) or the
  LOCATION is wrong — it is relative to the data source, so
  `LOCATION = 'orders'` means `bronze/orders`, not the container root.
- **COPY INTO fails with a path error.** Replace `<storage-account>`
  and check the batch folder exists under `landing/`. The wildcard
  `landing/*/orders.csv` needs at least one dated batch folder.
- **"MERGE is not supported" error.** You are running Project 02's
  Databricks SQL in the dedicated pool — it does not apply here. The
  load proc in `02-load-warehouse.sql` is the Synapse equivalent.
- **Serverless view fails with an access error.** Serverless reads as
  your Azure AD identity — grant yourself Storage Blob Data Reader
  (Step 2) and make sure you are signed in to Synapse Studio with
  that same account.
- **The pool is still billing.** You forgot Step 8. Pause it now —
  `az synapse sql pool pause` — and check the portal to confirm the
  status is Paused.

## Cleanup

```bash
# Pause first if you want to keep the data but stop the billing:
az synapse sql pool pause --name retaildw \
  --workspace-name <synapse-workspace> --resource-group rg-synapse-dev

# Delete everything:
az group delete --name rg-synapse-dev --yes --no-wait
```

Deleting the resource group removes the workspace, pool, storage, and
Key Vault. The Synapse managed resource group
(`rg-syn-<workspace>-managed`) is deleted automatically with it.

## What I did not test

No Azure subscription was available when this project was written, so
no script has run against a real Synapse workspace. The Bicep
compiles clean, the T-SQL was reviewed line by line against dedicated
and serverless pool syntax, and the data generator runs — but the
first real run is your Step 4. If a step fails as written, that is a
bug in the guide: note the step and the error message.

## What to learn next

- **Project 03 — dbt on Databricks:** the same star schema as dbt
  models, with tests and docs, on the lakehouse.
- **Project 06 — Microsoft Fabric end to end:** the lakehouse and
  warehouse in one SaaS workspace, no infrastructure to manage.
