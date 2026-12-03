# Project 06 — Microsoft Fabric End to End

Build the same retail sales flow as Projects 01 and 02 — but entirely
inside Microsoft Fabric: lakehouse, Spark notebooks, Warehouse, semantic
model, and a Power BI report. No Azure subscription is needed for any of
it: the whole project runs on the **60-day free Fabric trial**.

## What this project proves

- **Microsoft Fabric lakehouse** — OneLake storage, Delta tables by
  default, and the built-in SQL analytics endpoint on every lakehouse.
- **Fabric Spark notebooks** — PySpark notebooks (the same code style
  as the Databricks notebooks in Project 02, adapted to Fabric) that
  build Bronze → Silver → Gold.
- **Fabric Warehouse** — the Gold marts loaded into a Warehouse with
  T-SQL, so the same data is queryable two ways: lakehouse tables and
  warehouse tables.
- **Semantic model + DAX** — a real semantic model on top of the Gold
  tables with relationships and measures (total revenue, order count,
  average order value), not a screenshot of one.
- **Power BI report** — a two-page report built on that semantic model,
  following the spec in `report/report-spec.md`.
- **The trial path** — everything here runs on the free 60-day Fabric
  trial capacity. This project costs **$0** to prove.

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic CSVs\nproducts, customers, orders"] --> GEN["data-generator\n(Project 02's script)"]
    GEN --> FILES["Lakehouse Files\nFiles/landing/<batch-date>/"]
    FILES --> NB1["Notebook 01\nlakehouse ingest"]
    NB1 --> BRZ["Lakehouse Tables\nbronze_* (Delta)"]
    BRZ --> NB2["Notebook 02\ntransform silver"]
    NB2 --> SLV["Lakehouse Tables\nsilver_* (Delta)"]
    SLV --> NB3["Notebook 03\ngold marts"]
    NB3 --> GOLD["Lakehouse Tables\ngold_* (Delta)"]
    GOLD --> WH["Fabric Warehouse\nCTAS from lakehouse"]
    GOLD --> SM["Semantic model\nrelationships + DAX"]
    WH --> SM
    SM --> RPT["Power BI report\n2 pages"]
    SQL["SQL analytics endpoint\n(built into the lakehouse)"] -.-> SM
```

**Data flow, step by step:**

1. The Project 02 data generator creates three synthetic CSVs in a
   dated folder. You upload them to the lakehouse `Files/landing/`
   area (drag and drop in the portal — no Azure CLI, no storage keys).
2. **Notebook 01** reads the CSVs with explicit schemas, adds audit
   columns (`_ingest_timestamp`, `_source_file`, `_batch_date`), and
   writes Delta tables to the lakehouse (`bronze_products`,
   `bronze_customers`, `bronze_orders`), partitioned by `_batch_date`.
3. **Notebook 02** deduplicates on business keys, validates (positive
   prices/amounts, totals that reconcile, emails that look like
   emails), and builds the Silver tables. Orders that fail validation
   go to `silver_quarantine_orders` with a reason.
4. **Notebook 03** builds Gold: `gold_dim_product`,
   `gold_dim_customer`, `gold_dim_date`, `gold_fact_sales` (idempotent
   anti-join insert), plus `gold_monthly_revenue` and
   `gold_top_products`.
5. **Warehouse** (optional but included): `warehouse/01-load-warehouse.sql`
   copies the Gold tables into a Fabric Warehouse with CTAS, so the
   marts exist as warehouse tables too.
6. **Semantic model**: built on the Gold tables (from the lakehouse
   SQL endpoint or from the Warehouse — the model definition in
   `semantic-model/` works for either), with the relationships and DAX
   measures from `semantic-model/measures.md`.
7. **Report**: built on the semantic model, two pages, following
   `report/report-spec.md`.

## Prerequisites

- A Microsoft account (any Microsoft account — a personal one, **not**
  a work tenant account). No Azure subscription is needed.
- A web browser. Everything in this project is done in the Fabric
  portal at https://app.fabric.microsoft.com — there is no Bicep, no
  Azure CLI, and no local install except Python for the data
  generator.
- Python 3.10+ (standard library only — the generator has no
  dependencies).
- About 60–90 minutes the first time (most of it is the trial
  activation and the first Spark session starting).

> **Fabric capacity is created in the portal, not with Bicep.**
> There is deliberately no `infra/` folder in this project. Fabric
> trial capacity is activated from the Account manager in the portal,
> and workspaces attach to it. Do not try to deploy it with ARM or
> Bicep — that is not how Fabric capacity works.

## Project layout

```text
06-fabric-end-to-end/
├── README.md                 # this file
├── .gitignore
├── notebooks/
│   ├── 01_lakehouse_ingest.py  # Files CSVs -> Bronze Delta tables
│   ├── 02_transform_silver.py  # Bronze -> Silver dims + orders_clean + quarantine
│   └── 03_gold_marts.py        # Silver -> Gold star schema + aggregates
├── warehouse/
│   ├── 01-load-warehouse.sql   # CTAS: Gold lakehouse tables -> Warehouse
│   └── 02-verify.sql           # reconciliation: lakehouse vs warehouse
├── semantic-model/
│   ├── semantic-model.json     # model definition: tables, relationships, measures
│   └── measures.md             # the DAX measures, with explanations
├── report/
│   └── report-spec.md          # two-page report spec: visuals, fields, filters
├── proof/
│   └── README.md               # live-run proof lands here (screenshots + video)
└── data-generator/              # REUSED from Project 02 — see below
```

## Step 0 — Start the free Fabric trial (60 days, $0)

1. Go to https://app.fabric.microsoft.com and sign in with your
   Microsoft account.
2. Click your profile picture (top right) → **Account manager** →
   **Start trial**.
3. Pick the trial capacity region closest to you (East US or East US 2
   if you are in the US) and click **Activate**.
4. You now have a trial capacity for **60 days** — F4 or F64 capacity
   (Microsoft assigns one of the two), all Fabric workloads, up to
   1 TB of OneLake storage. No credit card is required, and no Azure
   subscription is involved.

Trial limits worth knowing: Copilot and the AI experiences are not
available on trial, Private Link is disabled, and the trial ends
after 60 days (or sooner if you cancel it). None of that blocks this
project. When the trial ends, your workspaces become inactive — so
capture the screenshots and video for `proof/` before day 60.

Check your trial status any time: **OneLake catalog → Govern →
Capacities → Trial**.

## Step 1 — Create the workspace

1. In the Fabric portal, click **Workspaces** (left nav) → **+ New
   workspace**.
2. Name: `retail-fabric-dev`.
3. Under **License mode**, pick **Fabric trial** (your trial capacity
   from Step 0). If it offers a choice of capacities, pick the trial
   one.
4. Click **Apply**. Open the new workspace.

## Step 2 — Create the lakehouse

1. Inside the workspace, click **+ New item → Lakehouse**.
2. Name: `retail_lakehouse`. Click **Create**.
3. The lakehouse opens. You will see **Tables** and **Files** in the
   Explorer on the left, and the **SQL analytics endpoint** is created
   automatically with it (you will use it in Step 6).

## Step 3 — Generate the sample data

This project **reuses the Project 02 generator** — same retail domain,
same catalog, same batch-aware options (including `--id-offset`, so a
second batch never collides with the first). Do not copy it; run it
from its own folder:

```bash
cd ../02-databricks-medallion-lakehouse/data-generator
python3 generate_data.py --orders 5000 --out ./output
```

This creates `./output/<today>/products.csv` (50 products),
`customers.csv` (200 customers), and `orders.csv` (5,000 orders).
The data is entirely synthetic — fake names, fake emails, random
amounts. Use `--help` for options (row counts, dates, seed).

## Step 4 — Upload batch 1 to the lakehouse Files area

1. In the lakehouse, open **Files** in the Explorer.
2. Create a folder named `landing`, then inside it a folder named
   with today's date (`YYYY-MM-DD`, the folder the generator
   printed — it must match the `BATCH_DATE` you set in notebook 01).
3. Drag and drop the three CSVs from
   `./output/<batch-date>/` into `Files/landing/<batch-date>/`.
   (Or use the **Upload** button and select the three files.)

Verify: `Files/landing/<batch-date>/` should list `products.csv`,
`customers.csv`, `orders.csv`.

## Step 5 — Import the notebooks and run them in order

1. In the workspace, click **+ New item → Notebook** (or **Import**
   → **Notebook** and choose the `.py` file). Import the three files
   from `notebooks/` one at a time, keeping their file names.
   (Fabric reads the `# CELL ----------` markers, so each file opens
   as a multi-cell notebook.)
2. In each notebook, use **Explorer → Attach a lakehouse** and attach
   `retail_lakehouse`. This is what makes the `Files/...` paths and
   the `saveAsTable` calls land in your lakehouse.
3. At the top of notebook **01**, set the two settings:
   - `BATCH_DATE`: the batch folder you uploaded, e.g. `2026-12-02`.
   - `LOAD_MODE`: `full`.
   Then **Run all**. Expected: 50 products, 200 customers, 5,000
   orders written to Bronze.
4. Run notebook **02**. Expected: `silver_dim_product` 50 rows,
   `silver_dim_customer` 200 rows, `silver_orders_clean` 5,000 rows,
   `silver_quarantine_orders` 0 rows (the generator only makes valid
   data — quarantine is proven by the rules, not by this batch).
5. Run notebook **03**. Expected: `gold_fact_sales` 5,000 rows,
   `gold_monthly_revenue` and `gold_top_products` populated, and the
   revenue in the fact matching `SUM(total_amount)` in
   `silver_orders_clean`.
6. Check the tables in the lakehouse Explorer: under **Tables** you
   should see the bronze, silver, and gold tables, each showing its
   row count. Clicking a table previews its data — that preview is
   the quickest sanity check in the whole project.

> **First Spark session is slow.** The first cell in a notebook can
> take several minutes while the Spark session starts. Later cells
> in the same session run fast. Do not re-run a "stuck" first cell —
> wait for the session.

## Step 6 — (Optional) Load the Gold marts into a Warehouse

This step proves the same Gold data as warehouse tables. It is
optional — the semantic model in Step 7 works from the lakehouse
SQL endpoint alone — but it is the part that makes this project a
lakehouse *and* a warehouse.

1. In the workspace, click **+ New item → Warehouse**. Name:
   `retail_warehouse`. Click **Create**.
2. Open the Warehouse, go to the **SQL editor**, and run
   `warehouse/01-load-warehouse.sql` (paste it in, or open the file
   and run it section by section). It creates the warehouse tables
   with CTAS from the lakehouse Gold tables. The three-part names
   (`retail_lakehouse.dbo.gold_fact_sales`) must match your
   lakehouse name — edit them if you named it differently.
3. Run `warehouse/02-verify.sql` and check the counts match the
   lakehouse Gold tables exactly.

## Step 7 — Build the semantic model

Build it from the lakehouse SQL analytics endpoint (or from the
Warehouse if you did Step 6 — the model definition is the same
either way).

1. In the lakehouse, click the **SQL analytics endpoint** (top right
   of the lakehouse view, or find it in the workspace item list).
   Click **New semantic model**.
2. Select the Gold tables: `gold_dim_product`, `gold_dim_customer`,
   `gold_dim_date`, `gold_fact_sales`, `gold_monthly_revenue`,
   `gold_top_products`. (If you are building from the Warehouse
   instead, pick the same tables there — the Warehouse tables keep
   the same `gold_` names, so this model definition and the DAX in
   `measures.md` work unchanged.)
3. Click **Confirm**, then open the model in the **Model view**.
4. Check the relationships — Fabric auto-detects most of them from
   the column names, but verify each one against
   `semantic-model/semantic-model.json`:
   - `gold_fact_sales[product_key]` → `gold_dim_product[product_key]`
     (many to one, single direction)
   - `gold_fact_sales[customer_key]` → `gold_dim_customer[customer_key]`
     (many to one, single direction)
   - `gold_fact_sales[date_key]` → `gold_dim_date[date_key]`
     (many to one, single direction)
   - `gold_monthly_revenue[date_key]` → `gold_dim_date[date_key]`
     (many to one, single direction)
   Delete any auto-detected relationship that is not in that list.
5. Add the measures from `semantic-model/measures.md` — **Total
   Revenue**, **Order Count**, **Average Order Value**, **Total
   Quantity** — by clicking **New measure** in the model view and
   pasting each DAX expression.
6. Save the model as `retail_semantic_model`.

> `semantic-model/semantic-model.json` is the **definition** of the
> model — tables, columns, relationships, and measures in one file
> so a reviewer can see exactly what the model contains. It is not
> an import file: Fabric builds semantic models in the portal, so
> follow the steps above to build it. Do not invent a `.pbix` — there
> is no binary file in this project.

## Step 8 — Build the report

1. With the semantic model open, click **New report** (or in the
   workspace, **+ New item → Report**, and pick
   `retail_semantic_model` as the data source).
2. Build the two pages exactly as specified in
   `report/report-spec.md`: an **Overview** page (KPI cards, monthly
   revenue line, revenue by category, top 10 products) and a
   **Product detail** page (category slicer, product table, revenue
   by country).
3. Save the report as `retail_sales_report`.

## Step 9 — Verify everything

In the lakehouse SQL analytics endpoint (or the Warehouse), run
these checks and compare with the expected results:

```sql
-- Bronze kept everything that arrived
SELECT COUNT(*) FROM bronze_orders;            -- expect 5,000
-- Silver cleaned without losing a row
SELECT COUNT(*) FROM silver_orders_clean;      -- expect 5,000
SELECT COUNT(*) FROM silver_quarantine_orders; -- expect 0
-- Gold reconciles: fact revenue must equal Silver's order total
SELECT SUM(total_amount) FROM gold_fact_sales;
SELECT SUM(total_amount) FROM silver_orders_clean;
-- the two numbers must be identical
-- Aggregates are populated
SELECT COUNT(*) FROM gold_monthly_revenue;     -- expect 3 or 4 (one row per month in the data)
SELECT * FROM gold_top_products;               -- expect 10 rows
```

Then open the report and check: the KPI cards show the same revenue
as the SQL above, the monthly line has one point per month, and
clicking a category in the bar chart filters the top-10 table. If
any number disagrees, the mismatch is in the notebook that built
that table — re-run it and check its printed counts.

## Cost notes (approximate, East US, pay-as-you-go)

| Item | ~Cost |
|---|---|
| Fabric trial capacity (60 days, F4/F64, all workloads, 1 TB OneLake) | **$0** |
| OneLake storage for this data volume | $0 inside the trial (1 TB included) |
| **Total to prove this project** | **$0** |

After the trial ends, the same work on a paid capacity would be:
F2 (2 capacity units) at $0.36/hour, about $263/month if left
running. Capacity bills per second while it exists, so pause it (or
let the trial lapse and delete the workspace) when the demo is done.
Do not buy a paid capacity just for this project — the trial covers
it, and it lasts 60 days.

## Troubleshooting

- **No "Start trial" button:** your Microsoft account may already
  have a trial (one per account), or your tenant admin disabled
  trials. Try a different personal Microsoft account, or use the
  paid F2 route in the cost notes — but do not buy capacity before
  checking the first option.
- **Workspace shows "Power BI" license mode instead of Fabric
  trial:** the workspace was created before the trial was activated.
  Activate the trial first (Step 0), then create the workspace.
- **Notebook cannot see `Files/landing/...`:** the lakehouse is not
  attached to the notebook. Use **Explorer → Attach a lakehouse**
  and pick `retail_lakehouse`, then re-run the first cell.
- **Notebook 01 finds no files:** the `BATCH_DATE` setting at the
  top of the notebook must match the landing folder name exactly
  (`YYYY-MM-DD`). Check `Files/landing/` in the lakehouse to see
  the folder names.
- **First cell hangs for minutes:** that is the Spark session
  starting, not a hang. Wait. If it errors after ~10 minutes, stop
  the session (Session → Stop) and run it again.
- **Semantic model relationships are wrong or missing:** Fabric
  auto-detects from column names, and it guesses wrong when two
  tables share a column name. Delete the wrong ones and create the
  four relationships from Step 7 by hand.
- **Report visuals are blank:** the semantic model has no data —
  usually the Gold tables are empty because notebook 03 was run
  before notebook 02 finished. Re-run 02, then 03, then refresh the
  model (Home → Refresh in the report).
- **Warehouse CTAS fails with an object-not-found error:** the
  three-part name must be `<lakehouse-name>.dbo.<table>`. Check the
  lakehouse name in the workspace item list and edit the SQL to
  match. The warehouse and the lakehouse must be in the same
  workspace.

## Cleanup (important)

- **Before day 60:** capture the screenshots and the walkthrough
  video for `proof/` — after the trial ends the workspace goes
  inactive and the data is not recoverable without a paid capacity.
- Delete the workspace when the demo is done: workspace settings
  (⋯) → **Delete workspace**. This removes the lakehouse, the
  Warehouse, the semantic model, and the report in one step.
- The trial itself ends automatically after 60 days; there is
  nothing to cancel and no card on file, so there is no bill.
- The generated CSVs on your machine are unaffected.

## What was NOT tested live

This project was built and verified on a machine with **no Fabric
trial and no Azure subscription**: the notebooks compile, the JSON
parses, the SQL was carefully reviewed — but no notebook has ever
run against a real Fabric lakehouse. The first real run is yours,
following Steps 0–9 above. If a step fails as written, that is a
bug in the guide: note the step and the error message.

## What to learn next

- **Project 03** (dbt on Databricks) rebuilds the same retail flow
  as dbt models with tests and docs on top of the lakehouse, so you
  can compare the Fabric notebook approach with dbt's versioned,
  tested models.
- **Project 10** (the capstone) wires this whole portfolio together
  — ADF ingest, the Databricks lakehouse, the Synapse warehouse, and
  a Fabric report — into one platform with tests and monitoring.
