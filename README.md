# Azure Data Engineering Projects

A hands-on portfolio of 10 end-to-end data engineering projects on Microsoft Azure,
built step by step. Every project is deployable from this repo: infrastructure as
code (Bicep), pipelines, SQL, sample-data generators, and a build guide you can
follow start to finish.

**Author:** Manuel Landry Cheumagou — Azure Data Engineer
**Stack:** Azure Data Factory, Azure Databricks, Microsoft Fabric, Azure Synapse,
dbt, SQL, Python, ADLS Gen2

## Projects

| # | Project | What it proves | Status |
|---|---------|----------------|--------|
| 01 | [Retail ETL with ADF](01-adf-retail-etl/) | ADF pipelines: CSV → ADLS Gen2 (bronze) → Azure SQL star schema (gold), daily trigger | ✅ Complete |
| 02 | [Medallion lakehouse with Databricks + Delta Lake](02-databricks-medallion-lakehouse/) | Bronze/Silver/Gold in a lakehouse, PySpark, incremental loads | ✅ Complete |
| 03 | [dbt on Databricks (models, tests, docs)](03-dbt-databricks/) | dbt models, tests, docs on the lakehouse — Azure-native, no Snowflake | ✅ Complete |
| 04 | [Real-time streaming with Event Hubs + Databricks](04-eventhubs-streaming/) | Live order events via Event Hubs, Structured Streaming Bronze/Silver/Gold | ✅ Complete |
| 05 | [Synapse warehouse](05-synapse-warehouse/) | Dedicated SQL pool, star schema, serverless SQL views | ✅ Complete |
| 06 | [Microsoft Fabric end to end](06-fabric-end-to-end/) | Lakehouse, notebooks, semantic model, report | ✅ Complete |
| 07 | [Incremental loads & SCD Type 2 framework](07-incremental-scd2/) | Watermark pattern, reusable for any source | ✅ Complete |
| 08 | [Data quality & observability](08-data-quality-observability/) | Validation rules, pipeline monitoring, alerts, quality dashboard | ✅ Complete |
| 09 | [CI/CD for data pipelines with Bicep + GitHub Actions](09-cicd-pipelines/) | IaC + pipeline deployment, dev to prod | ✅ Complete |
| 10 | [Capstone: full modern data platform](10-capstone-platform/) | Ingest → lakehouse → warehouse → Power BI, with tests and monitoring | ✅ Complete |

## How to use this repo

1. Pick a project folder and read its `README.md` first — each one is
   self-contained, with prerequisites, architecture, and a step-by-step guide.
2. Every project follows the same layout:

```text
NN-project-name/
├── README.md          # what it proves, architecture, build guide, costs, cleanup
├── infra/             # Bicep files (no secrets, ever)
├── adf/ | notebooks/  # pipeline / notebook definitions
├── sql/               # DDL and stored procedures
├── data-generator/    # Python script that makes synthetic sample data
└── .gitignore
```

3. All data is synthetic. Nothing here contains real customer information,
   real credentials, or secrets. Secrets are passed at deploy time only
   (see each project's README).

## Cost note

See [COSTS.md](COSTS.md) for the full per-project breakdown (East US,
pay-as-you-go, checked Dec 2, 2026). Short version: **one demo run of all
10 projects costs ~$30–45** — deploy, run, capture the screenshots and
video, then pause or delete. Leaving everything running 24/7 would be
~$1,200+/month, almost all of it an idle Synapse pool and Fabric
capacity, so the rule is: pause the pool, terminate the cluster, delete
the resource group when the demo is done. Project 06 (Fabric) is $0 on
Microsoft's 60-day free trial.

## Contributing / questions

This is a learning portfolio. If a step doesn't work as written, that's a bug
in the guide — please open an issue describing the step and the error.
