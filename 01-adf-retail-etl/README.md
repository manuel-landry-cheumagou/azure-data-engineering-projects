# Project 01 — Retail Sales ETL with Azure Data Factory

Build a daily ETL pipeline that takes retail sales data from flat files, lands it
in a data lake, cleans it, and loads a star schema in Azure SQL Database —
the classic bronze → silver → gold pattern, done the way production teams do it.

## What this project proves

- **Azure Data Factory** — Copy activities, datasets, linked services,
  parameters, and a scheduled trigger, all defined as JSON you can deploy.
- **ADLS Gen2** — a lake with separate `landing` (raw files as received) and
  `bronze` (typed Parquet) zones.
- **Azure SQL Database** — staging tables (silver) plus a star schema
  (`fact_sales`, `dim_product`, `dim_customer`, `dim_date`) with a
  stored procedure that does the gold load, including a slowly changing
  dimension (Type 1) merge.
- **Key Vault + Managed Identity** — no passwords in pipelines; ADF
  authenticates to storage and SQL with its own managed identity, and the
  SQL connection string lives in Key Vault.
- **Infrastructure as code** — everything deploys with Bicep, repeatable
  in any subscription.

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic CSVs\nproducts, customers, orders"] --> GEN["data-generator\nPython script"]
    GEN --> LAND["ADLS Gen2\nlanding/"]
    LAND --> ADF["Azure Data Factory\npl_retail_sales_daily"]
    ADF --> BRZ["ADLS Gen2\nbronze/ (Parquet)"]
    BRZ --> STG["Azure SQL\nstg_* tables (silver)"]
    STG --> PROC["Stored procedure\nusp_load_gold"]
    PROC --> GOLD["Azure SQL\nfact_sales + dims (gold)"]
    KV["Azure Key Vault\nSQL connection string"] -.-> ADF
    ADF -.->|"Managed Identity"| LAND
    ADF -.->|"Managed Identity"| BRZ
```

**Data flow, step by step:**

1. The Python generator creates three synthetic CSVs: `products.csv`,
   `customers.csv`, `orders.csv`.
2. You upload them to the `landing` container in ADLS Gen2.
3. The daily ADF pipeline runs three Copy activities: landing CSV → Parquet
   files in `bronze` (typed, compressed, partitioned by ingestion date).
4. Three more Copy activities load the bronze Parquet files into SQL
   staging tables (`stg_products`, `stg_customers`, `stg_orders`).
   This is the **silver** layer: typed columns, no business rules yet.
5. A Stored Procedure activity runs `dbo.usp_load_gold`, which merges
   staging into the dimensions (SCD Type 1: update changed attributes,
   insert new rows) and inserts new fact rows. This is the **gold** layer.
6. The pipeline is triggered daily at 02:00 UTC by `trg_daily_0200utc`.

## Prerequisites

- An Azure subscription (a free account works; see costs below).
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli)
  installed and logged in (`az login`).
- [Bicep](https://learn.microsoft.com/azure/azure-resource-manager/bicep/install)
  — comes with recent Azure CLI versions (`az bicep install`).
- Python 3.10+ (standard library only — the generator has no dependencies).
- [Azure Data Studio](https://learn.microsoft.com/azure-data-studio/download)
  or SSMS to run the SQL scripts.
- About 30 minutes.

## Project layout

```text
01-adf-retail-etl/
├── README.md                 # this file
├── .gitignore
├── infra/
│   ├── main.bicep            # wires the modules together
│   ├── main.parameters.json  # non-secret parameters (edit the values)
│   └── modules/
│       ├── storage.bicep     # ADLS Gen2 account + landing/bronze containers
│       ├── keyvault.bicep    # Key Vault + SQL connection-string secret
│       ├── sql.bicep         # Azure SQL logical server + database (Basic)
│       └── datafactory.bicep # Data Factory + managed identity
├── adf/
│   ├── linkedServices/       # ls_adls2, ls_azuresql, ls_keyvault
│   ├── datasets/             # landing CSVs, bronze Parquet, SQL staging tables
│   ├── pipelines/
│   │   └── pl_retail_sales_daily.json
│   └── triggers/
│       └── trg_daily_0200utc.json
├── sql/
│   ├── 00-create-schema.sql  # staging tables + star schema DDL
│   ├── 01-load-gold.sql      # dbo.usp_load_gold stored procedure
│   └── 02-verify.sql         # row counts + sample queries to check the load
└── data-generator/
    └── generate_data.py      # makes the synthetic CSVs
```

## Step 1 — Deploy the infrastructure

1. Open a terminal in this project folder.
2. Edit `infra/main.parameters.json` and set:
   - `environment`: `dev` (or any short lowercase name).
   - `location`: your region, e.g. `eastus`.
   - `sqlAdminLogin`: e.g. `sqladmin` (keep the default unless you have a reason).
   - Do **not** put the SQL password in this file.
3. Create a resource group (replace `rg-retail-etl-dev` if you like):

```bash
az group create --name rg-retail-etl-dev --location eastus
```

4. Deploy. You will be prompted for the SQL admin password — type it in the
   terminal; it is never written to a file:

```bash
az deployment group create \
  --resource-group rg-retail-etl-dev \
  --template-file infra/main.bicep \
  --parameters infra/main.parameters.json \
  --parameters sqlAdminPassword='<a-strong-password>'
```

   Use a password with at least 12 characters, upper/lowercase, a digit,
   and a symbol. Store it in a password manager — you need it again in
   Step 4.

5. When the deployment finishes, note the outputs: `storageAccountName`,
   `dataFactoryName`, `sqlServerName`, `sqlDatabaseName`, `keyVaultName`.
   You can also list them with:

```bash
az deployment group show \
  --resource-group rg-retail-etl-dev \
  --name main \
  --query properties.outputs
```

## Step 2 — Create the schema and stored procedure

1. Connect to the Azure SQL database with Azure Data Studio or SSMS,
   using the SQL admin login and the password from Step 1.
   (If your IP is blocked, the Bicep template already allows Azure
   services; for your own workstation you may need to add a firewall rule
   in the portal under the SQL server → Networking → Add your client IP.)
2. Open `sql/00-create-schema.sql` and run it. It creates the `stg`
   schema (staging tables) and the star schema (`dim_product`,
   `dim_customer`, `dim_date`, `fact_sales`). The stored procedure
   itself is a separate file — that's the next step.
3. Open `sql/01-load-gold.sql` and run it. It creates
   `dbo.usp_load_gold`, the stored procedure the pipeline calls.
4. Do **not** run `sql/02-verify.sql` yet — there is no data until Step 5.

## Step 3 — Generate the sample data

```bash
cd data-generator
python3 generate_data.py --orders 5000 --out ./output
```

This creates `./output/products.csv` (50 products), `./output/customers.csv`
(200 customers), and `./output/orders.csv` (5,000 orders, dated over the
last 90 days). The data is entirely synthetic — fake names, fake emails,
random amounts. Use `--help` for options (row counts, start date, seed).

## Step 4 — Upload the CSVs to the landing zone

```bash
# from the data-generator folder
az storage blob upload-batch \
  --account-name <storageAccountName> \
  --destination landing \
  --source ./output \
  --auth-mode login
```

Replace `<storageAccountName>` with the output from Step 1. The `landing`
container already exists (created by Bicep). If you prefer the portal:
Storage account → Containers → `landing` → Upload, and select the three CSVs.

## Step 5 — Import the Data Factory definitions

The `adf/` folder holds the pipeline as JSON files, exactly as Data Factory
exports them. There are two ways to get them into your factory:

**Option A — Azure Data Factory UX (recommended if you are learning ADF):**

1. Open the Data Factory in the Azure portal → **Author**.
2. Create the three linked services first (Manage → Linked services → New):
   - `ls_keyvault`: Azure Key Vault, select your vault.
   - `ls_adls2`: Azure Data Lake Storage Gen2, authentication **Managed
     Identity**, and pick your storage account. (The managed identity
     already has Storage Blob Data Contributor from the Bicep deploy.)
   - `ls_azuresql`: Azure SQL Database, and paste the connection string
     **from Key Vault**: in the linked-service form, choose
     **Azure Key Vault** as the connection-string source and select the
     `sql-connection-string` secret.
3. Create the datasets (Author → Datasets → New) matching the JSON files
   in `adf/datasets/`: three DelimitedText datasets on `landing`
   (`products.csv`, `customers.csv`, `orders.csv`), three Parquet datasets
   on `bronze`, and three Azure SQL Table datasets for
   `stg_products`, `stg_customers`, `stg_orders`.
4. Create the pipeline from `adf/pipelines/pl_retail_sales_daily.json`:
   in the pipeline canvas use **Import** (the `...` menu) or recreate the
   activities by hand following the JSON — 3 Copy activities
   (landing → bronze), 3 Copy activities (bronze → staging), then a
   Stored Procedure activity calling `dbo.usp_load_gold`.
5. Create the trigger from `adf/triggers/trg_daily_0200utc.json`
   (Manage → Triggers → New, schedule daily 02:00 UTC) and attach it to
   the pipeline. Leave it **stopped** for now — you will run the pipeline
   manually first.

**Option B — ARM/Bicep deployment (faster, for repeat runs):**

The linked services, datasets, pipeline, and trigger in `adf/` are
ARM-ready JSON. You can deploy them with the Azure CLI once the factory
exists — see `adf/README.md` in this folder for the exact commands.
(Option A is recommended the first time: seeing the pipeline in the canvas
teaches you more than a deploy command does.)

## Step 6 — Run the pipeline and verify

1. In Data Factory → **Author** → open `pl_retail_sales_daily` →
   **Debug** (or **Add trigger → Trigger now**). Watch the run in
   **Monitor**: all 7 activities should succeed.
2. Check the bronze zone: `bronze/products/`, `bronze/customers/`,
   `bronze/orders/` should each contain one Parquet file.
3. Run `sql/02-verify.sql` in Azure Data Studio. Expected results with
   the default generated data:

| Check | Expected |
|---|---|
| `stg_orders` rows | 5,000 |
| `dim_product` rows | 50 |
| `dim_customer` rows | 200 |
| `fact_sales` rows | 5,000 |
| `fact_sales` total amount | matches `SELECT SUM(total_amount) FROM stg_orders` |

4. If any count is off, check the pipeline run's activity error messages
   in **Monitor** — the most common cause is a typo in a dataset path
   (see Troubleshooting below).

## Step 7 — Turn on the daily trigger

Once the manual run is green, start the trigger (Manage → Triggers →
`trg_daily_0200utc` → Start). From then on the pipeline runs every day at
02:00 UTC. For a real feed you would drop the next day's CSVs into
`landing` before 02:00 UTC; the pipeline always reads whatever files are
there.

## Cost notes (approximate, East US, pay-as-you-go)

| Resource | Tier | ~Monthly cost |
|---|---|---|
| Azure SQL Database | Basic (5 DTU) | ~$5 |
| Storage account (ADLS Gen2) | Standard, hot | < $1 for this data volume |
| Data Factory | Pay per run | ~$1 per 1,000 activity runs |
| Key Vault | Standard | < $1 |
| **Total while running** | | **~$6–$8 / month** |

The Basic SQL tier is deliberately small — this is a learning project.
For larger data, move to Standard S0 or serverless.

## Troubleshooting

- **"Login failed for user" from the pipeline:** the SQL linked service
  is reading the wrong secret, or the password changed. Check the
  `sql-connection-string` secret in Key Vault.
- **Copy activity fails with 403 on storage:** the Data Factory managed
  identity needs Storage Blob Data Contributor on the storage account.
  The Bicep template grants it; if you created resources by hand, add
  the role assignment in the portal (Storage account → Access Control).
- **Parquet files missing in bronze:** the landing Copy activities failed
  — check the file names in `landing` are exactly `products.csv`,
  `customers.csv`, `orders.csv`.
- **Fact rows fewer than staging rows:** orders referencing a product or
  customer that isn't in the dimension are skipped by design (the proc
  inner-joins to the dims). With generated data this should not happen;
  if it does, check `stg_products` / `stg_customers` loaded fully.
- **Bicep deploy fails on the SQL password:** the password must be 8+
  characters with upper, lower, digit, and symbol, and must not contain
  the login name.

## Cleanup (important — stops the billing)

```bash
az group delete --name rg-retail-etl-dev --yes --no-wait
```

This deletes the storage account, Data Factory, SQL server/database, and
Key Vault in one step. The generated CSVs on your machine are unaffected.

## What to learn next

- **Project 02** rebuilds this same retail flow as a medallion lakehouse
  in Databricks, so you can compare the ADF/SQL approach with Spark.
- **Project 07** turns the gold load into a reusable incremental-load /
  SCD Type 2 framework instead of the Type 1 merge used here.
