# Project 08 — Data Quality & Observability

A validation framework plus monitoring and alerting for the retail
pipelines. The same six quality rules run in two places — a Python
runner that checks the files *before* upload, and stored procedures
that check the tables *after* the ADF load — and every failure is
logged, quarantined, and alerted on. Pipeline runs go to Log Analytics,
where KQL queries and a workbook turn them into a dashboard you can
actually watch.

The point of this project: a pipeline that loads bad data silently is
worse than a pipeline that fails. Here, bad data fails loudly, the bad
rows are kept out of the way, and someone gets an email.

## What this project proves

- **Data validation as code** — six rules (row count, null keys,
  uniqueness, referential integrity, valid ranges, freshness) defined
  once in `checks/rules.py` and mirrored in SQL
  (`dbo.usp_run_quality_checks`), so the local runner and the pipeline
  agree on what "good data" means.
- **Quarantine, not deletion** — bad rows go to `dq.dq_quarantine` with
  the rule that caught them and the reason, so nothing is lost and
  everything is auditable.
- **Failure paths in ADF** — the pipeline's check activity fails the
  run on purpose when a blocking rule fails, and the quarantine step
  runs *on the failure path* (`dependsOn: Failed`).
- **Azure Monitor alerting** — a metric alert on pipeline failures
  plus a scheduled KQL alert on check failures, both wired to an
  action group (email).
- **Observability with KQL** — pipeline failure rate, slowest
  activities, check failures over time, and data freshness, all as
  queries you can paste into Log Analytics, plus a workbook template
  for the dashboard.
- **Infrastructure as code** — everything deploys with Bicep,
  repeatable in any subscription.

## Architecture

```mermaid
flowchart LR
    CSV["Synthetic CSVs\n+ manifest.json"] --> RUN["checks/check_runner.py\nR01..R06, local"]
    RUN -->|PASS| LAND["ADLS Gen2\nlanding/"]
    RUN -->|FAIL| Q1["quarantine/\nper-rule CSVs"]
    LAND --> ADF["Azure Data Factory\npl_retail_quality_daily"]
    ADF --> BRZ["ADLS Gen2\nbronze/ (Parquet)"]
    BRZ --> STG["Azure SQL\nstg_* tables (silver)"]
    STG --> PROC["Stored procedure\nusp_load_gold"]
    PROC --> GOLD["Azure SQL\nfact_sales + dims (gold)"]
    GOLD --> CHK["Stored procedure\nusp_run_quality_checks"]
    CHK -->|PASS| OK["Run succeeds\nresults in dq_check_results"]
    CHK -->|FAIL| Q2["Stored procedure\nusp_quarantine_bad_rows"]
    Q2 --> QT["Azure SQL\ndq_quarantine"]
    ADF -.->|"diagnostic logs"| LAW["Log Analytics\nADFPipelineRun / ActivityRun"]
    RUN -.->|"optional --send-to-log-analytics"| DQ["Log Analytics\nDQCheckResults_CL"]
    LAW --> KQL["KQL queries\n+ workbook dashboard"]
    DQ --> KQL
    LAW --> AL1["Alert: pipeline failure\n(metric)"]
    DQ --> AL2["Alert: check failure\n(scheduled query)"]
    AL1 --> AG["Action group\n(email)"]
    AL2 --> AG
```

**How it works, step by step:**

1. The generator makes the three CSVs plus `manifest.json` (the source
   control total). With `--inject-faults` it also adds bad rows.
2. **Before upload**, `checks/check_runner.py` runs rules R01–R06
   against the files. A failure writes a results JSON and a quarantine
   CSV per failed rule. With `--fail-on-error` it exits 1, so CI can
   gate on it.
3. The ADF pipeline runs Project 01's load (landing → bronze →
   staging → gold), then `Run_Quality_Checks` executes
   `dbo.usp_run_quality_checks`, which runs the same six rules against
   the staging and gold tables and logs each result to
   `dq.dq_check_results`.
4. If a blocking rule fails, the check activity **fails on purpose**
   (RAISERROR), the pipeline takes the failure path, and
   `Quarantine_Bad_Rows` copies the offending rows into
   `dq.dq_quarantine`.
5. Two alerts fire: the metric alert (any failed pipeline run) and the
   scheduled-query alert (a FAIL in `DQCheckResults_CL` in the last
   hour). Both email the action group.
6. The workbook shows pipeline health, check failures, and freshness
   from the Log Analytics data.

**One honest trade-off:** the checks run *after* the load, so they
**detect** bad data but don't **prevent** it reaching gold — a negative
amount that the load accepts is already in `fact_sales` by the time
the check fails (see `sql/03-verify.sql`, query 7). The quarantine
records it, the alert fires, and the fix is: correct the source, delete
the fact row, reload. If you want prevention instead of detection, run
the checks on staging *before* the gold load and gate it — that is the
pattern Project 07's framework is built for.

## The six rules

| ID | Rule | Where it runs |
|----|------|---------------|
| R01 | Row count: files match `manifest.json` (Python) / staging matches gold (SQL) | Both |
| R02 | No null keys (`order_id`, `customer_id`, `product_id`) | Both |
| R03 | Uniqueness: `order_id` unique, customer `email` unique | Both |
| R04 | Referential integrity: orders point at real products/customers | Both |
| R05 | Valid ranges: quantities and amounts > 0, `total = quantity x unit_price` | Both |
| R06 | Freshness: newest order no older than 7 days before the run date | Both |

Every rule is `blocking`: one failure fails the run. Severity is stored
on the rule so a team can relax a rule to `warning` later.

## Prerequisites

- An Azure subscription (a free account works; see costs below).
- [Azure CLI](https://learn.microsoft.com/cli/azure/install-azure-cli)
  installed and logged in (`az login`).
- [Bicep](https://learn.microsoft.com/azure/azure-resource-manager/bicep/install)
  — comes with recent Azure CLI versions (`az bicep install`).
- Python 3.10+ (standard library only — nothing to install).
- [Azure Data Studio](https://learn.microsoft.com/azure-data-studio/download)
  or SSMS to run the SQL scripts.
- Project 01's folder (`../01-adf-retail-etl/`), for its SQL scripts —
  this project builds on the Project 01 load.
- About 45 minutes.

## Project layout

```text
08-data-quality-observability/
├── README.md                 # this file
├── .gitignore
├── checks/
│   ├── rules.py              # the six rule definitions (single source of truth)
│   ├── check_runner.py       # local runner: CSVs -> results JSON + quarantine CSVs
│   └── README.md             # how to run checks locally, how to add a rule
├── sql/
│   ├── 00-create-schema.sql  # dq.dq_check_results + dq.dq_quarantine
│   ├── 01-log-results.sql    # usp_log_check_result, usp_run_quality_checks,
│   │                         # usp_quarantine_bad_rows
│   ├── 02-quality-score.sql  # vw_latest_check_summary + vw_data_quality_score
│   └── 03-verify.sql         # queries to check the framework recorded correctly
├── kql/
│   ├── 00-pipeline-failure-rate.kql
│   ├── 01-slowest-activities.kql
│   ├── 02-check-failures-over-time.kql
│   └── 03-data-freshness.kql
├── adf/
│   ├── linkedServices/       # ls_adls2, ls_azuresql, ls_keyvault (as Project 01)
│   ├── datasets/             # landing CSVs, bronze Parquet, SQL staging tables,
│   │                         # + ds_quarantine_orders
│   ├── pipelines/
│   │   └── pl_retail_quality_daily.json   # load + checks + quarantine path
│   └── triggers/
│       └── trg_daily_0230utc.json        # daily 02:30 UTC
├── dashboard/
│   ├── dashboard-spec.md     # workbook spec: tiles, charts, what each answers
│   └── workbook-template.json # deployable Azure Monitor Workbook
├── data-generator/
│   └── generate_data.py      # synthetic CSVs + manifest.json, --inject-faults
├── infra/
│   ├── main.bicep            # wires the modules together
│   ├── main.parameters.json  # non-secret parameters (edit the values)
│   └── modules/
│       ├── storage.bicep     # ADLS Gen2 + landing/bronze/quarantine containers
│       ├── keyvault.bicep    # Key Vault + SQL connection-string secret
│       ├── sql.bicep         # Azure SQL logical server + database (Basic)
│       ├── datafactory.bicep # Data Factory + managed identity
│       └── loganalytics.bicep # workspace + diagnostic setting + action
│                             # group + 2 alert rules
└── proof/
    └── README.md             # live-run evidence lands here (run pending)
```

## Step 1 — Deploy the infrastructure

1. Open a terminal in this project folder.
2. Edit `infra/main.parameters.json` and set:
   - `environment`: `dev` (or any short lowercase name).
   - `location`: your region, e.g. `eastus`.
   - `sqlAdminLogin`: e.g. `sqladmin` (keep the default unless you have a reason).
   - `alertEmail`: **your own email address** — the default
     (`change-me@example.com`) is a placeholder on a reserved domain
     and never delivers. The alerts fire to this address.
   - Do **not** put the SQL password in this file.
3. Create a resource group (replace `rg-data-quality-dev` if you like):

```bash
az group create --name rg-data-quality-dev --location eastus
```

4. Deploy. You will be prompted for the SQL admin password — type it in
   the terminal; it is never written to a file:

```bash
az deployment group create \
  --resource-group rg-data-quality-dev \
  --template-file infra/main.bicep \
  --parameters infra/main.parameters.json \
  --parameters sqlAdminPassword='<a-strong-password>'
```

   Use a password with at least 12 characters, upper/lowercase, a digit,
   and a symbol. Store it in a password manager — you need it again in
   Step 2.

5. When the deployment finishes, note the outputs: `storageAccountName`,
   `dataFactoryName`, `sqlServerName`, `sqlDatabaseName`, `keyVaultName`,
   `workspaceName`, `workspaceCustomerId`. The workspace customer ID is
   what the check runner needs for `--send-to-log-analytics`.

## Step 2 — Create the schemas and procedures

This project checks Project 01's tables, so create those first:

1. Connect to the Azure SQL database with Azure Data Studio or SSMS,
   using the SQL admin login and the password from Step 1. (If your IP
   is blocked, the Bicep template already allows Azure services; for
   your own workstation you may need to add a firewall rule in the
   portal under the SQL server → Networking → Add your client IP.)
2. Run Project 01's `../01-adf-retail-etl/sql/00-create-schema.sql`
   (staging + star schema), then
   `../01-adf-retail-etl/sql/01-load-gold.sql` (the `usp_load_gold`
   procedure the pipeline calls).
3. Run this project's `sql/00-create-schema.sql` (the `dq` schema,
   `dq_check_results`, `dq_quarantine`).
4. Run `sql/01-log-results.sql` (the three check procedures).
5. Run `sql/02-quality-score.sql` (the two views).
6. Do **not** run `sql/03-verify.sql` yet — there is no data until
   Step 5.

## Step 3 — Generate clean data and check it locally

```bash
cd data-generator
python3 generate_data.py --orders 5000 --out ./output
cd ../checks
python3 check_runner.py --input ../data-generator/output
```

Expected: all six rules PASS, quality score 100. If a rule fails on
clean data, the generator or the rule has a bug — stop and look at the
details before uploading anything.

## Step 4 — Upload the CSVs and import the ADF definitions

```bash
# from the data-generator folder
az storage blob upload-batch \
  --account-name <storageAccountName> \
  --destination landing \
  --source ./output \
  --auth-mode login
```

Replace `<storageAccountName>` with the output from Step 1. Upload the
three CSVs (not `manifest.json` — the manifest is for the local runner;
the pipeline reads the files).

Import the ADF definitions the same way as Project 01: either in the
portal UX (Option A in Project 01's README) or from the command line
(Option B — see `adf/README.md` in this folder). The pipeline is
`pl_retail_quality_daily`; leave the trigger **stopped** for now.

## Step 5 — Run the pipeline on clean data and verify

1. In Data Factory → **Author** → open `pl_retail_quality_daily` →
   **Debug** (or **Add trigger → Trigger now**). Watch the run in
   **Monitor**: all 9 activities should succeed, including
   `Run_Quality_Checks`.
2. Run `sql/03-verify.sql`. Expected with the default generated data:

| Check | Expected |
|---|---|
| Quality score (latest run) | 100.0 |
| Rules passed | 6 of 6 |
| `dq_quarantine` rows | 0 |
| `fact_sales` rows | 5,000 |

3. In Log Analytics (portal → your workspace → Logs), run
   `kql/00-pipeline-failure-rate.kql`. The run should appear with a
   0% failure rate. (Logs can take a few minutes to arrive.)

## Step 6 — Fault demo, part 1: the local runner catches everything

```bash
cd data-generator
python3 generate_data.py --orders 5000 --inject-faults --out ./output-faulty
cd ../checks
python3 check_runner.py --input ../data-generator/output-faulty \
    --out ./check-results-faulty.json --quarantine-dir ./quarantine
```

Expected: R02, R03, R04, R05 FAIL; R01 and R06 PASS; overall FAIL;
quality score 33.3 (2 of 6 rules passed); 20 rows quarantined across
four files (`R02.csv`, `R03.csv`, `R04.csv`, `R05.csv`). Open one
quarantine file and read the `reason` column — each bad row says why
it failed. R01 passes because the row counts still match the manifest
(the manifest counts the faulty files as written); R06 passes because
the newest order is still recent.

## Step 7 — Fault demo, part 2: the pipeline catches what reaches it

Not every fault reaches the checks — each layer stops what it can, and
that layering is the lesson:

| Fault | Where it stops |
|---|---|
| Blank `customer_id` (null keys) | The staging Copy activity fails — an empty string cannot convert to INT. The pipeline fails at load, before the checks. |
| Duplicate `order_id` | The gold load fails — the unique constraint on `fact_sales.order_id` rejects the second copy, and the transaction rolls back. The pipeline fails at load. |
| Orphan orders | Load fine (the gold load skips them by inner join); **R04 catches them**. |
| Negative amounts | Load fine (no CHECK constraints); **R05 catches them**. |

So for the pipeline demo, inject only the faults the load tolerates:

```bash
cd data-generator
python3 generate_data.py --orders 5000 --faults orphans,negatives --out ./output-faulty2
cd ../checks
python3 check_runner.py --input ../data-generator/output-faulty2
# Expected: R04 and R05 FAIL, the rest PASS.
```

Then upload `./output-faulty2` to `landing` (same command as Step 4)
and run the pipeline again. This time:

1. The load activities succeed. `Run_Quality_Checks` **fails** (the
   procedure raises an error because blocking rules failed) — the
   pipeline run shows Failed, which is the designed behaviour.
2. `Quarantine_Bad_Rows` runs on the failure path and copies 10 rows
   into `dq.dq_quarantine` (5 orphans + 5 negatives).
3. The **pipeline failure alert** fires (a run failed) and emails the
   action group. Check your inbox.
4. Run `sql/03-verify.sql`: latest quality score 66.7 (4 of 6 passed),
   quarantine has 10 rows. Query 7 shows the 5 negative orders that
   reached `fact_sales` before the checks ran — the detect-vs-prevent
   trade-off from the Architecture section.
5. Forward the local results to Log Analytics and watch the second
   alert fire (needs the workspace id + key from the portal):

```bash
export LOG_ANALYTICS_WORKSPACE_ID=<workspaceCustomerId from Step 1>
export LOG_ANALYTICS_SHARED_KEY=<primary key from the portal>
python3 check_runner.py --input ../data-generator/output-faulty2 \
    --send-to-log-analytics
```

   Then run `kql/02-check-failures-over-time.kql` — the R04/R05
   failures appear in `DQCheckResults_CL`, and the scheduled-query
   alert fires within 15 minutes.

To reset after the demo: fix the source (regenerate clean data),
reload, and run the pipeline again. The quarantine table keeps the old
rows as history; the new run's quarantine is separate by `run_date`.

## Step 8 — Turn on the trigger and the dashboard

1. Once a manual run is green, start the trigger (Manage → Triggers →
   `trg_daily_0230utc` → Start). It runs daily at 02:30 UTC, 30
   minutes after Project 01's 02:00 run, so the two pipelines never
   fight over the same staging tables.
2. Deploy the workbook: portal → Monitor → Workbooks → New → Advanced
   Editor → paste `dashboard/workbook-template.json` → Apply. See
   `dashboard/dashboard-spec.md` for what each tile answers.
3. Set a budget alert in Cost Management for the resource group
   (suggested: $10/month) so a forgotten resource can't surprise you.

## Cost notes (approximate, East US, pay-as-you-go)

| Resource | Tier | ~Cost |
|---|---|---|
| Azure SQL Database | Basic (5 DTU) | ~$5 / month |
| Storage account (ADLS Gen2) | Standard, hot | < $1 / month for this data volume |
| Data Factory | Pay per run | ~$1 per 1,000 activity runs |
| Key Vault | Standard | < $1 / month |
| Log Analytics | Pay-As-You-Go (~$2.30/GB ingested) | < $1 / month — the demo ingests kilobytes a day |
| **Total while running** | | **~$5–$8 / month** |

The SQL database is the only real cost, and it is the same database
Project 01 uses — if you run both projects in one resource group and
one database, you pay for it once, not twice.

## Troubleshooting

- **"Login failed for user" from the pipeline:** the SQL linked service
  is reading the wrong secret, or the password changed. Check the
  `sql-connection-string` secret in Key Vault.
- **Copy activity fails with 403 on storage:** the Data Factory managed
  identity needs Storage Blob Data Contributor on the storage account.
  The Bicep template grants it; if you created resources by hand, add
  the role assignment in the portal.
- **Copy_Orders_To_Staging fails with a conversion error:** the CSV
  has a blank `customer_id` (or another non-numeric value in a numeric
  column). That is the null-key fault from the demo — see Step 7. The
  load fails before the checks by design.
- **Load_Gold fails with a unique constraint violation on
  `fact_sales.order_id`:** the staging data has a duplicate `order_id`.
  Same story: the duplicate fault from the demo. Dedupe the source (or
  use Project 07's framework) and reload.
- **Run_Quality_Checks fails:** read the error — it names the failing
  rules. Then check `dq.dq_check_results` for the details and
  `dq.dq_quarantine` for the rows. This is the pipeline working as
  designed, not a bug.
- **KQL queries return nothing:** the diagnostic setting takes a few
  minutes to start delivering logs, and `DQCheckResults_CL` does not
  exist until the first `--send-to-log-analytics` run. Wait 5–10
  minutes and check the workspace's Usage table.
- **No alert email arrived:** check the `alertEmail` parameter value
  (the default placeholder never delivers), check spam, and check the
  action group in the portal (Monitor → Alerts → Action groups) for a
  failed notification.
- **Bicep deploy fails on the SQL password:** the password must be 8+
  characters with upper, lower, digit, and symbol, and must not contain
  the login name.

## Cleanup (important — stops the billing)

```bash
az group delete --name rg-data-quality-dev --yes --no-wait
```

This deletes the storage account, Data Factory, SQL server/database,
Key Vault, and Log Analytics workspace in one step. The generated CSVs
on your machine are unaffected. If you shared one resource group with
Project 01, delete only this project's resources instead — or keep the
shared ones and delete the workspace and action group by hand.

## What was NOT tested live

This project was built and verified on a machine with **no Azure
subscription**: the Bicep compiles clean, the Python compiles, the
generator runs in both clean and `--inject-faults` modes, the JSON
parses, and the SQL was carefully reviewed — but no pipeline has ever
run against a real Data Factory and no alert has ever fired. The first
real run is yours, following Steps 1–8 above. If a step fails as
written, that is a bug in the guide: note the step and the error
message. The live-run evidence (screenshots + walkthrough video) goes
in `proof/` once the run happens.

## What to learn next

- **Project 07** turns the gold load into a reusable incremental-load /
  SCD Type 2 framework — including dedupe in staging, which is the
  proper fix for the duplicate-order failure in Step 7.
- **Project 09** deploys this project's Bicep and ADF definitions from
  GitHub Actions, and adds the check runner to CI with
  `--fail-on-error`, so bad data never reaches the lake in the first
  place.
- **Project 10** (capstone) wires this quality framework into the full
  platform: every layer gets checked, and the workbook becomes the
  platform's health page.
