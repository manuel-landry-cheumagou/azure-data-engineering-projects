# Project costs (East US, pay-as-you-go, USD, Dec 2026)

All prices are Microsoft list rates for East US, checked Dec 2, 2026. Your
region and agreement can change them slightly. Demo data in every project
is tiny (a few MB), so storage is pennies everywhere and is not listed
per project — budget under $1/month total for storage across the whole
portfolio while data is kept.

**Two numbers matter per project:**

- **Demo run** — deploy, run end to end, capture the screenshots and
  video for the `proof/` folder, then pause or delete everything. This is
  what proving each project actually costs.
- **Left running** — what the same project costs per month if you never
  pause or delete anything. The rule for this portfolio: never leave
  compute running. Pause the Synapse pool, terminate Databricks clusters,
  delete the resource group when the demo is done.

## Per-project costs

| # | Project | What you pay for | ~Demo run | ~Left running / mo |
|---|---|---|---|---|
| 01 | Retail ETL with ADF | Azure SQL Basic ~$5/mo + ADF orchestration $1/1,000 runs, copy $0.25/DIU-hour | ~$1 | ~$6–8 |
| 02 | Medallion lakehouse (Databricks) | Premium all-purpose cluster ~$1.10/hr while running | ~$5–7 | ~$800 if left on 24/7 — don't |
| 03 | dbt on Databricks | Jobs cluster ~$0.55/hr; dbt Core is free | ~$2–3 | ~$0 with the cluster stopped |
| 04 | Streaming (Event Hubs + Databricks) | Basic namespace $0.015/hr (~$11/mo) + cluster ~$1.10/hr | ~$4–5 | ~$12–15 (namespace up, cluster stopped) |
| 05 | Synapse warehouse | Dedicated pool DW100c $1.20/hr running, ~$0 paused | ~$4–5 | ~$876 if left on 24/7 — don't; ~$1 paused |
| 06 | Fabric end to end | **$0 on the 60-day free Fabric trial** (F4/F64, all workloads) | $0 on trial | F2 $0.36/hr, ~$263/mo after the trial |
| 07 | Incremental loads & SCD Type 2 | ADF + Azure SQL Basic (same as 01) | ~$1–2 | ~$6–8 |
| 08 | Data quality & observability | ADF + Log Analytics + Azure SQL Basic | ~$1–3 | ~$5–8 |
| 09 | CI/CD for data pipelines | GitHub Actions is free on a public repo; Bicep deploys 01's infra | ~$0 | $0 |
| 10 | Capstone: full modern data platform | ADF + Databricks Jobs + serverless Synapse ($5/TB scanned) + Power BI Pro $10/mo | ~$10–15 | ~$20–25 (everything paused except SQL + Pro) |

## Totals

- **One demo run of all 10 projects: ~$30–45.**
- **Everything left running 24/7: ~$1,200+/month** — almost all of it the
  Synapse pool (~$876) and Fabric capacity (~$263) sitting idle. Never do
  this.
- **Everything paused or deleted between uses: ~$30–50/month** (a SQL
  Basic database here, an Event Hubs namespace there, Power BI Pro).

## Rates used

- ADF: orchestration $1 per 1,000 runs, copy $0.25 per DIU-hour, data
  flows $0.274 per vCore-hour (Microsoft pricing page, East US).
- Databricks: Premium all-purpose $0.55/DBU-hour, Jobs $0.30/DBU-hour,
  plus the VM underneath. Single-node Standard_DS3_v2 works out to
  ~$1.10/hr interactive and ~$0.55/hr as Jobs. **Standard tier no longer
  exists for new workspaces** — Microsoft retired it Oct 1, 2026, and new
  workspaces must be Premium. (Projects 02 and 04 were corrected to
  Premium on Dec 2, 2026.)
- Event Hubs Basic: $0.015 per throughput-unit hour (~$11/month for 1 TU)
  plus $0.028 per million ingress events.
- Synapse dedicated SQL pool DW100c: $1.20/hr compute while running,
  storage-only when paused.
- Fabric: F2 $0.36/hr ($262.80/month) pay-as-you-go. The **60-day free
  Fabric trial** (F4 or F64 capacity, all workloads, 1 TB OneLake, no
  credit card required) covers Project 06 for $0.
- Power BI Pro: $10/user/month (capstone report viewing/sharing).

## Tips

- **No subscription yet?** A new Azure free account includes $200 of
  credit for 30 days — enough to prove the first few projects.
- **Cheapest habit:** deploy → run → screenshot/video → delete the
  resource group. A deleted resource group stops billing the same day.
- **Watch out for:** a Databricks cluster left running overnight, a
  Synapse pool never paused, and a Fabric capacity never paused. Those
  three are the classic surprise bills.
