# Project 02 — Medallion Lakehouse with Databricks + Delta Lake

Build a Bronze → Silver → Gold lakehouse on ADLS Gen2 with PySpark
notebooks in Azure Databricks — the same retail sales flow as Project 01,
rebuilt the Spark way, plus a watermark-based incremental load so only
new data moves each day.

## What this project proves

- **Azure Databricks + PySpark** — notebooks that read, transform, and
  write Delta tables, with explicit schemas and widget parameters.
- **Delta Lake** — ACID tables with MERGE (SCD Type 1), time travel
  available on every table, and schema enforcement.
- **Medallion architecture** — Bronze (raw + audit columns), Silver
  (cleaned, deduplicated, quarantined), Gold (star schema + reporting
  aggregates), each in its own ADLS Gen2 container.
- **Data quality, enforced** — dedupe on business keys, email and
  amount validation, orphan detection; bad rows go to a quarantine
  table with a reason instead of being silently dropped.
- **Incremental loads** — a watermark stored in a Delta control table,
  a reusable `run_incremental()` function, and an end-to-end demo that
  loads a second batch without reprocessing the first.
- **Key Vault-backed secret scope** — notebooks read the storage key
  from Key Vault; no secret ever appears in a notebook or a file.
- **Infrastructure as code** — Databricks workspace, ADLS Gen2, and
  Key Vault all deploy with Bicep.

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic CSVs\nproducts, customers, orders"] --> GEN["data-generator\nPython script"]
    GEN --> LAND["ADLS Gen2\nlanding/<batch-date>/"]
    LAND --> NB1["Notebook 01\nbronze ingest"]
    NB1 --> BRZ["ADLS Gen2\nbronze/ (Delta)"]
    BRZ --> NB2["Notebook 02\nsilver clean"]
    NB2 --> SLV["ADLS Gen2\nsilver/ (Delta)"]
    SLV --> NB3["Notebook 03\ngold aggregate"]
    NB3 --> GOLD["ADLS Gen2\ngold/ (Delta)"]
    BRZ --> NB4["Notebook 04\nincremental load"]
    NB4 --> GOLD
    NB4 --> WM["Delta control table\nwatermarks"]
    KV["Azure Key Vault\nadls-account-key"] -.-> NB1
    KV -.-> NB2
    KV -.-> NB3
    KV -.-> NB4
```

**Data flow, step by step:**

1. The Python generator creates three synthetic CSVs per batch, in a
   dated folder (`output/<batch-date>/products.csv`, `customers.csv`,
   `orders.csv`). Batch 1 is the backfill; batch 2 (later dates, offset
   IDs) is the incremental demo.
2. You upload the batch folder to the `landing` container.
3. **Notebook 01** reads the CSVs with explicit schemas, adds three
   audit columns (`_ingest_timestamp`, `_source_file`, `_batch_date`),
   and writes Delta tables to `bronze/`, partitioned by `_batch_date`.
   Bronze keeps the data exactly as it arrived.
4. **Notebook 02** deduplicates on business keys, validates (positive
   prices/amounts, totals that reconcile, emails that look like emails),
   and MERGEs the dimensions into Silver (SCD Type 1). Orders that fail
   validation go to `silver.quarantine_orders` with a reason.
5. **Notebook 03** builds Gold: `gold_dim_product`,
   `gold_dim_customer`, `gold_dim_date` (generated from the fact's date
   range), `fact_sales` (idempotent anti-join insert), plus two
   reporting aggregates, `gold_monthly_revenue` and `gold_top_products`.
6. **Notebook 04** loads only orders newer than the stored watermark
   into the fact, then advances the watermark. Run it again with no new
   data and it inserts zero rows.

## Prerequisites

- An Azure subscription (a free account works; see costs below).
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli)
  installed and logged in (`az login`).
- [Bicep](https://learn.microsoft.com/azure/azure-resource-manager/bicep/install)
  — comes with recent Azure CLI versions (`az bicep install`).
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html)
  (for the secret scope in Step 2) — or do Step 2 in the workspace UI.
- Python 3.10+ (standard library only — the generator has no dependencies).
- About 45 minutes the first time (most of it is the workspace and
  cluster starting).

## Project layout

```text
02-databricks-medallion-lakehouse/
├── README.md                 # this file
├── .gitignore
├── infra/
│   ├── main.bicep            # wires the modules together
│   ├── main.parameters.json  # non-secret parameters (edit the values)
│   └── modules/
│       ├── storage.bicep     # ADLS Gen2 + landing/bronze/silver/gold/checkpoints
│       ├── databricks.bicep  # Databricks workspace (Premium tier)
│       └── keyvault.bicep    # Key Vault + adls-account-key secret
├── notebooks/
│   ├── 01_bronze_ingest.py   # landing CSVs -> Bronze Delta tables
│   ├── 02_silver_clean.py    # Bronze -> Silver dims + orders_clean + quarantine
│   ├── 03_gold_aggregate.py  # Silver -> Gold star schema + aggregates
│   └── 04_incremental_load.py# watermark-based incremental load + refresh
├── sql/
│   ├── 00-verify-bronze.sql  # row counts + audit-column checks
│   ├── 01-verify-silver.sql  # dedupe, validation, and orphan checks
│   └── 02-verify-gold.sql    # fact reconciliation + sample report queries
└── data-generator/
    └── generate_data.py      # makes the synthetic CSVs, batch-aware
```

## Step 1 — Deploy the infrastructure

1. Open a terminal in this project folder.
2. Edit `infra/main.parameters.json` and set:
   - `environment`: `dev` (or any short lowercase name).
   - `location`: your region, e.g. `eastus`.
   - `databricksSku`: `premium` (the default — Standard was retired Oct 1, 2026; Premium is also needed for Unity Catalog, which this project does not use).
   - There is no password to set for this project — the only secret is
     the storage account key, which Bicep reads from the storage
     account and writes straight into Key Vault.
3. Create a resource group (replace `rg-lakehouse-dev` if you like):

```bash
az group create --name rg-lakehouse-dev --location eastus
```

4. Deploy:

```bash
az deployment group create \
  --resource-group rg-lakehouse-dev \
  --template-file infra/main.bicep \
  --parameters infra/main.parameters.json
```

5. When the deployment finishes, note the outputs:
   `storageAccountName`, `databricksWorkspaceName`,
   `databricksWorkspaceUrl`, `keyVaultName`, `keyVaultUri`. You can
   also list them with:

```bash
az deployment group show \
  --resource-group rg-lakehouse-dev \
  --name main \
  --query properties.outputs
```

## Step 2 — Create the Key Vault-backed secret scope

The notebooks read the storage key with
`dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")`.
That scope has to exist in the workspace and point at the Key Vault
from Step 1. Two ways:

**Option A — Databricks CLI (fastest):**

```bash
# Log in once (opens a browser for Azure AD sign-in):
databricks configure

# Create the scope (replace the vault URI and resource ID with your own):
databricks secrets create-scope \
  --scope lakehouse-kv \
  --scope-backend-type AZURE_KEYVAULT \
  --resource-id /subscriptions/<subscription-id>/resourceGroups/rg-lakehouse-dev/providers/Microsoft.KeyVault/vaults/<keyVaultName> \
  --dns-name https://<keyVaultName>.vault.azure.net/
```

Find the vault resource ID with:
`az keyvault show --name <keyVaultName> --query id -o tsv`.
The DNS name is the `keyVaultUri` output from Step 1.

**Option B — Workspace UI:**

Open the workspace URL from Step 1 → click your username (top right)
→ **Settings** → **Secrets** → **Create secret scope** → name it
`lakehouse-kv`, backend **Azure Key Vault**, paste the same resource
ID and DNS name.

Verify it worked: in a notebook, run
`dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")` —
it should return a value (Databricks redacts it in the output).
If it errors, the scope name, vault URI, or resource ID is wrong.

## Step 3 — Create the cluster

1. In the workspace, go to **Compute** → **Create compute**.
2. Settings that matter for this project:
   - **Single node** (tick the box) — this workload does not need a
     multi-node cluster, and single-node is much cheaper.
   - **Runtime 14.3 LTS** (Spark 3.5, Scala 2.12) or newer LTS.
   - **Node type Standard_DS3_v2** (4 cores, 14 GB).
   - **Auto-terminate after 30 minutes** of inactivity.
   - Leave everything else at the defaults.
3. Click **Create compute** and wait for it to start (a few minutes).
4. Stop the cluster when you are done for the day — Databricks bills
   per second while it runs, and an idle running cluster is the most
   common surprise bill in this project.

## Step 4 — Generate the sample data

Batch 1 — the backfill (5,000 orders over the last 90 days):

```bash
cd data-generator
python3 generate_data.py --orders 5000 --out ./output
```

This creates `./output/<today>/products.csv` (50 products),
`customers.csv` (200 customers), and `orders.csv` (5,000 orders).
The data is entirely synthetic — fake names, fake emails, random
amounts. Use `--help` for options (row counts, dates, seed).

> **Same domain as Project 01, different generator.** This generator
> shares Project 01's product catalog, but adds `--id-offset` and
> `--batch-date` so a second batch never collides with the first —
> that is what the incremental demo in Step 6 needs.

## Step 5 — Upload batch 1 to the landing zone

```bash
# from the data-generator folder; replace <batch-date> with today's date
# (the folder name the generator printed) and <storageAccountName> with
# the output from Step 1
az storage blob upload-batch \
  --account-name <storageAccountName> \
  --destination landing/<batch-date> \
  --source ./output/<batch-date> \
  --auth-mode login
```

If you prefer the portal: Storage account → Containers → `landing` →
create a folder named `<batch-date>` → Upload, and select the three
CSVs into it.

## Step 6 — Import the notebooks and run them in order

1. In the workspace, go to **Workspace** → **Import** (or the
   **+ New → Notebook** menu → **Import**) and import the four `.py`
   files from `notebooks/` — one at a time, keeping their file names.
   (Databricks reads the `# COMMAND ----------` markers, so each file
   opens as a multi-cell notebook.)
2. Attach notebook **01** to the cluster from Step 3 and set the
   widgets at the top of the notebook:
   - `storage_account`: your storage account name from Step 1.
   - `batch_date`: the batch folder you uploaded, e.g. `2026-12-02`.
   - `load_mode`: `full`.
   Then **Run All**. Expected: 50 products, 200 customers, 5,000
   orders written to Bronze.
3. Run notebook **02** (widget: `storage_account`). Expected:
   `dim_product` 50 rows, `dim_customer` 200 rows, `orders_clean`
   5,000 rows, `quarantine_orders` 0 rows (the generator only makes
   valid data — quarantine is proven by the rules, not by this batch).
4. Run notebook **03** (widget: `storage_account`). Expected:
   `fact_sales` 5,000 rows, `gold_monthly_revenue` and
   `gold_top_products` populated, and the revenue in the fact matching
   `SUM(total_amount)` in `orders_clean`.
5. Verify each layer with the `sql/` files: paste them into a SQL
   notebook (or `%sql` cells) and check the results against the
   expectations written at the top of each file.

## Step 7 — The incremental demo (batch 2)

This is the part that proves the watermark works.

1. Generate batch 2 — 500 new orders, dated after batch 1, with IDs
   offset so nothing collides:

```bash
cd data-generator
python3 generate_data.py --orders 500 --start 2026-12-03 --days 7 \
  --seed 7 --id-offset 100000 --batch-date 2026-12-03 --out ./output
```

   (If batch 1's dates already reach December, pick a `--start` after
   batch 1's last order date — the watermark is the highest order_date
   already processed, so batch 2 must be strictly newer.)

2. Upload it to `landing/2026-12-03/` (same `upload-batch` command as
   Step 5, with the new folder).
3. Run notebook **01** again with `batch_date` = `2026-12-03` and
   `load_mode` = `append`. Bronze now holds batch 1 + batch 2.
4. Run notebook **02** again. The Silver MERGEs pick up the new
   products and customers; `orders_clean` is rebuilt from Bronze.
5. Run notebook **04**. It reads the watermark (batch 1's last order
   date), loads only the 500 new orders into `fact_sales`, refreshes
   the aggregates, and advances the watermark.
6. Run notebook **04** again. It should print "No new rows since the
   watermark" and insert zero rows — that is the idempotency proof.
7. Re-run `sql/02-verify-gold.sql`: `fact_sales` should now have
   5,500 rows and the revenue should still reconcile exactly with
   `orders_clean`.

## Cost notes (approximate, East US, pay-as-you-go)

| Resource | Tier | ~Cost |
|---|---|---|
| Databricks workspace | Premium | $0 (no workspace charge) |
| Databricks cluster | Single node, Standard_DS3_v2 | ~$1.10 / hour **while running** (Premium all-purpose: ~1.5 DBU × $0.55 + VM) |
| Storage account (ADLS Gen2) | Standard, hot | < $1 / month for this data volume |
| Key Vault | Standard | < $1 / month |
| **Total while running** | | **A few dollars a month if you stop the cluster between sessions** |

The cluster is the only real cost, and it bills per second. Stop it
when you finish a session (Compute → your cluster → Terminate).
Leaving a cluster running overnight is the classic Databricks bill
surprise — this project is designed so a stopped cluster costs $0.

## Troubleshooting

- **`Secret scope "lakehouse-kv" does not exist`:** Step 2 was
  skipped or the scope name is misspelled. Create it exactly as
  `lakehouse-kv` and retry.
- **403 on the storage account from a notebook:** the secret scope is
  reading the wrong vault, or the `adls-account-key` secret is missing.
  Check the vault in the portal — the secret should have been created
  by the Bicep deploy.
- **Notebook 01 finds no files:** the `batch_date` widget must match
  the landing folder name exactly (`YYYY-MM-DD`). List the `landing`
  container in the portal to see the folder names.
- **Notebook 02 shows quarantined rows with the default data:** that
  should not happen — check that batch 2's `--start` is after batch 1's
  last order date and that the IDs were offset (`--id-offset`).
  (Re-delivered files with colliding order IDs are handled by dedupe,
  not quarantine — they never reach the quarantine table.)
- **fact_sales has fewer rows than orders_clean:** orders whose product
  or customer is missing from the Silver dims are quarantined by
  design. Check `quarantine_orders` for the reasons.
- **Notebook 04 inserts 0 rows on the first run after batch 2:**
  the watermark is already past batch 2's dates. That happens if
  batch 2's `--start` was not after batch 1's last order date —
  regenerate batch 2 with a later `--start`.
- **Cluster fails to start:** the default single-node settings work in
  most regions; if the node type is unavailable in your region, pick
  Standard_DS3_v2's nearest equivalent (any 4-core DS-series node).

## Cleanup (important — stops the billing)

```bash
az group delete --name rg-lakehouse-dev --yes --no-wait
```

This deletes the storage account, Databricks workspace, and Key Vault
in one step. Terminate the cluster first if it is running (Compute →
your cluster → Terminate) so no DBUs accrue while the delete runs.
The generated CSVs on your machine are unaffected.

## What was NOT tested live

This project was built and verified on a machine with **no Azure
subscription**: the Bicep compiles clean, the notebooks compile, the
generator runs, and the SQL was carefully reviewed — but no notebook
has ever run against a real Databricks workspace. The first real run
is yours, following Steps 1–6 above. If a step fails as written,
that is a bug in the guide: note the step and the error message.

## What to learn next

- **Project 03** (dbt on Databricks) rebuilds the same retail flow as
  dbt models with tests and docs on top of the lakehouse, so you can
  compare the notebook approach with dbt's versioned, tested models.
- **Project 07** turns the watermark loader in notebook 04 into a
  reusable incremental-load / SCD Type 2 framework for any source.
