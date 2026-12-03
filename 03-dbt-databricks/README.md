# Project 03 — dbt on Databricks

Rebuild the same retail flow as Project 02 as versioned, tested dbt
models — instead of notebooks. Same Bronze sources, same star schema,
but every transformation is a named model with tests and generated
docs, so a change is a code review, not a notebook edit.

## What this project proves

- **dbt Core + Databricks adapter** — models, seeds, snapshots, tests,
  and docs, all versioned in Git.
- **Staging / intermediate / marts** — thin staging views (dedupe only),
  one enriched intermediate, and a reporting star schema.
- **Tests that mean something** — unique, not_null, relationships, and
  accepted_values on every layer, plus a custom singular test
  (`no_negative_order_totals`).
- **Incremental fact** — `fact_sales` merges on `order_id`, so a daily
  run only touches new orders.
- **SCD Type 2 snapshot** — `snap_products` keeps the full price/name
  history of every product (check strategy, no timestamp column needed).
- **Docs as a deliverable** — `dbt docs` generates a browsable site
  with lineage from Bronze sources to marts.
- **No secrets in the repo** — the profile reads host, HTTP path, and
  token from environment variables.

## Architecture

```mermaid
flowchart LR
    BRZ["Project 02 Bronze\nretail_lakehouse.bronze_*"] --> STG["staging (views)\nstg_products, stg_customers, stg_orders"]
    STG --> INT["intermediate (view)\nint_orders_enriched"]
    SEED["seed\nproduct_categories"] --> INT
    SEED --> DIM["dim_product"]
    INT --> DIM
    STG --> DIM
    INT --> FACT["fact_sales\n(incremental, merge)"]
    DIM --> MREV["monthly_revenue"]
    DIM --> TOP["top_products"]
    FACT --> MREV
    FACT --> TOP
    STG --> SNAP["snapshot\nsnap_products (SCD 2)"]
```

**Data flow, step by step:**

1. Project 02 notebook 01 has already written the three Bronze tables
   into `retail_lakehouse`. dbt only reads them — it never writes to
   the lakehouse schema.
2. **Staging** (`models/staging/`, views): one thin view per Bronze
   table — dedupe on the business key (latest ingested row wins) and,
   for customers, lower-cased/trimmed emails. No business rules here.
3. **Intermediate** (`models/intermediate/`, view):
   `int_orders_enriched` joins each order to its product, customer,
   and category family (from the `product_categories` seed), and
   recomputes the total (`computed_total`) so tests can catch rows
   that do not reconcile. LEFT JOINs on purpose — an order with an
   unknown product or customer keeps its NULLs here instead of
   vanishing.
4. **Marts** (`models/marts/`, tables): `dim_product` and
   `dim_customer` (SCD Type 1, surrogate keys from the
   `surrogate_key` macro), `dim_date` (calendar generated from the
   order dates), `fact_sales` (incremental merge on `order_id`,
   only orders whose product and customer both resolved),
   `monthly_revenue` and `top_products` (reporting aggregates).
5. **Snapshot** (`snapshots/snap_products.sql`): SCD Type 2 history
   of products, using the check strategy on name/category/price.
6. dbt writes everything into its own schema, **`retail_dbt`** —
   separate from Project 02's `retail_lakehouse` tables. The two star
   schemas sit side by side, so you can compare the notebook-built
   numbers with the dbt-built numbers (see Verify, below).

## Prerequisites

- Project 02 finished: the Bronze tables `bronze_products`,
  `bronze_customers`, `bronze_orders` exist in the `retail_lakehouse`
  schema. (`dbt seed` + `dbt run` need them; `dbt parse` does not.)
- An Azure subscription with a Databricks workspace (Premium tier —
  Standard was retired Oct 1, 2026) and either a cluster or a SQL
  warehouse to run against. Runtime 14.3 LTS, single-node
  Standard_DS3_v2, same as Project 02.
- Python 3.10+ and pip on your machine.
- A Databricks personal access token (workspace → user icon → Settings
  → Developer → Access tokens → Generate new token).

## Step 1 — Install dbt

```bash
pip install dbt-databricks
dbt --version
```

Verified Dec 3, 2026: this installs **dbt-core 1.12.7** and
**dbt-databricks 1.13.1**. (dbt v2 is now the default for brand-new
installs; this project was verified on the v1 line above. If you
install v2, the project files are the same shape, but expect the
`dbt --version` output and any deprecation notes to differ.)

## Step 2 — Set the connection (environment variables only)

Get the three values from your workspace:

- **Host:** workspace URL **without** `https://` — e.g.
  `adb-1234567890123456.7.azuredatabricks.net`. (The adapter adds the
  scheme itself; including `https://` breaks the connection.)
- **HTTP path:** from a cluster (Compute → your cluster → Advanced
  options → JDBC/ODBC → HTTP Path) or a SQL warehouse (SQL Warehouses
  → your warehouse → Connection details → HTTP Path). It looks like
  `/sql/1.0/warehouses/abc123…` or
  `/sql/protocolv1/o/1234567890123456/1111-222222-abcdef`.
- **Token:** the personal access token from Prerequisites.

```bash
export DATABRICKS_HOST="adb-1234567890123456.7.azuredatabricks.net"
export DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/abc123"
export DATABRICKS_TOKEN="dapi…"
```

Never put these values in a file. `profiles.yml` reads them from the
environment — that is the whole point. (On Windows PowerShell, use
`$env:DATABRICKS_HOST = "…"` instead of `export`.)

Optional: `DATABRICKS_CATALOG` (default `spark_catalog`, the Hive
metastore). If your workspace uses Unity Catalog, set it to your
catalog name.

## Step 3 — Check the connection

```bash
cd 03-dbt-databricks
dbt debug --profiles-dir .
```

Every check should be green, ending with `Connection test: OK`. If
it fails, see Troubleshooting.

## Step 4 — Load the seed

```bash
dbt seed --profiles-dir .
```

Loads `seeds/product_categories.csv` (6 rows: each category mapped to
a business-friendly family) as the `product_categories` table in the
`retail_dbt` schema.

## Step 5 — Build the models

```bash
dbt run --profiles-dir .
```

Builds 10 models in dependency order: 3 staging views, 1 intermediate
view, 6 mart tables. The first run is a full refresh; later runs are
incremental for `fact_sales` (only new `order_id`s are merged in).

## Step 6 — Run the tests

```bash
dbt test --profiles-dir .
```

44 tests: unique, not_null, relationships, accepted_values, plus the
custom `no_negative_order_totals` test. All should pass. If the
relationships tests fail, it means Bronze has orders pointing at
products or customers that do not exist — check Project 02's
`quarantine_orders` table for the same rows.

## Step 7 — Take the snapshot

```bash
dbt snapshot --profiles-dir .
```

Builds `snapshots.snap_products`, the SCD Type 2 history of products.
Current rows have `dbt_valid_to IS NULL`. To see it work: change a
`unit_price` in the source CSVs, re-run Project 02 notebooks 01 and
02, then `dbt run` and `dbt snapshot` here — the snapshot keeps both
the old and the new price, with dates.

## Step 8 — Generate the docs

```bash
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .
```

Opens the docs site in your browser: every model documented, with a
lineage graph from the Bronze sources through staging and intermediate
to the marts. Screenshot it for the `proof/` folder.

## Verify (the numbers must match Project 02)

Run these in Databricks SQL (or `dbt show` for the marts). The dbt
star schema and Project 02's notebook star schema are built from the
same Bronze data, so they must agree:

```sql
-- Row counts: dbt fact vs notebook fact
SELECT COUNT(*) AS dbt_fact_rows FROM retail_dbt.fact_sales;
SELECT COUNT(*) AS notebook_fact_rows FROM retail_lakehouse.fact_sales;

-- Revenue: dbt vs notebook (same total, to the cent)
SELECT ROUND(SUM(total_amount), 2) AS dbt_revenue FROM retail_dbt.fact_sales;
SELECT ROUND(SUM(total_amount), 2) AS notebook_revenue FROM retail_lakehouse.fact_sales;

-- Same top product by revenue in both
SELECT product_id, revenue FROM retail_dbt.top_products ORDER BY revenue DESC LIMIT 1;
SELECT product_id, revenue FROM retail_lakehouse.gold_top_products ORDER BY revenue DESC LIMIT 1;

-- Snapshot has one current row per product
SELECT COUNT(*) AS current_products
FROM retail_dbt.snapshots.snap_products
WHERE dbt_valid_to IS NULL;
```

Expected: counts and revenue identical; same top product; current
snapshot rows = 50 (one per product in the default data).

## Cost notes (approximate, East US, pay-as-you-go)

| Resource | Tier | ~Cost |
|---|---|---|
| Databricks workspace | Premium | $0 (no workspace charge) |
| Databricks cluster — Jobs | Single node, Standard_DS3_v2 | ~$0.55 / hour **while running** (Jobs DBUs $0.30 + VM) |
| Databricks cluster — interactive | Single node, Standard_DS3_v2 | ~$1.10 / hour **while running** (all-purpose DBUs $0.55 + VM) |
| Storage / Key Vault | (Project 02's) | $0 extra — this project adds no Azure resources |
| **Total for one demo run** | | **~$2–3** (a few hours on a Jobs cluster) |

dbt Core itself is free and open source. The only Azure cost is the
cluster time while `dbt run` / `dbt test` execute. Run dbt as a Jobs
cluster (or a SQL warehouse) rather than an interactive cluster and
the run costs about half. Stop the cluster when the run finishes —
see Project 02's cost notes for the same warning.

The Databricks **Trial (Premium – 14-Days Free DBUs)** tier also
applies here: 14 days of free DBUs on a pay-as-you-go subscription.
See the repo's `COSTS.md` for the full portfolio cost table.

## Troubleshooting

- **`dbt: command not found`:** the pip install went to a different
  Python. Use `python -m pip install dbt-databricks` and then
  `python -m dbt --version`.
- **`dbt debug` fails with a connection error:** the host is the most
  common cause — it must be the bare hostname, no `https://`. Next
  most common: the HTTP path belongs to a stopped cluster or a
  different workspace. Copy it fresh from the workspace UI.
- **`Invalid access token` (401):** the token expired or was copied
  with a trailing space. Generate a new one (Settings → Developer →
  Access tokens) and re-export `DATABRICKS_TOKEN`.
- **`Schema 'retail_dbt' does not exist`:** dbt creates the target
  schema automatically on `dbt run`. If you see this on `dbt seed`,
  run `dbt run --select stg_products` first, or create the schema
  once in Databricks SQL: `CREATE SCHEMA IF NOT EXISTS retail_dbt`.
- **`Table or view not found: retail_lakehouse.bronze_orders`:**
  Project 02 notebook 01 has not run yet, or it ran in a different
  workspace. Run Project 02 first — dbt reads its Bronze tables.
- **Relationships tests fail:** Bronze has orders for unknown
  products/customers. That is real data news, not a dbt bug — check
  Project 02's `quarantine_orders` for the same `order_id`s.
- **`dbt snapshot` says the snapshot already exists with a different
  configuration:** the snapshot table was created by an earlier run
  with different settings. Drop `snapshots.snap_products` in
  Databricks SQL and re-run `dbt snapshot`.
- **Deprecation warning about test arguments:** fixed in this repo —
  test arguments are nested under `arguments:` (dbt 1.10+ style).
  If you see it, you are reading an old copy of the files.

## Cleanup (important — stops the billing)

```bash
# Terminate the cluster (Compute → your cluster → Terminate).
# Then delete the whole Project 02 resource group, as in Project 02:
az group delete --name rg-lakehouse-dev --yes --no-wait
```

This project creates no Azure resources of its own — everything it
bills is Project 02's cluster time. Also revoke the personal access
token (Settings → Developer → Access tokens → Revoke) if you will
not use it again.

## What was NOT tested live

This project was built and verified on a machine with **no Azure
subscription**:

- `dbt parse` runs clean against the real adapter
  (dbt-core 1.12.7, dbt-databricks 1.13.1): 10 models, 1 seed,
  1 snapshot, 44 tests, 3 sources, 0 disabled, 0 warnings. (An
  earlier run flagged 5 deprecation warnings for test arguments;
  they were fixed to the nested `arguments:` style and the re-run
  is warning-free.)
- `dbt compile` was attempted and fails as expected without a live
  warehouse — it needs a real Databricks connection to render the
  SQL, and the dummy host refuses the connection. That is the
  correct behavior for a placeholder host, not a project bug.
- All YAML parses; all SQL was carefully reviewed against Spark SQL
  (same patterns as Project 02's notebooks, which use the same
  `sequence()`/`explode()` date generation and MERGE-free loads);
  no credentials, tokens, hosts, or subscription IDs anywhere in
  the files (verified by grep — the only match is a clearly fake
  example HTTP path in a comment in `profiles.yml`).
- No model has ever run against a real Databricks workspace. The
  first real run is yours, following Steps 1–8 above. If a step
  fails as written, that is a bug in the guide: note the step and
  the error message.

## What to learn next

- **Project 04** (Event Hubs streaming) is the same retail flow as
  a live stream — compare its Bronze/Silver/Gold with the dbt
  marts here.
- **Project 07** turns the watermark loader from Project 02
  notebook 04 into a reusable incremental-load / SCD Type 2
  framework — the snapshot in this project is the SCD Type 2 half
  of that story.
- **Project 09** (CI/CD) wires `dbt run` and `dbt test` into
  GitHub Actions, so the models build and test themselves on
  every push.
