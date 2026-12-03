# Proof — live run (pending)

The live-run proof for this project lands here after the Azure run:
screenshots of `dbt debug`, `dbt run`, `dbt test`, and `dbt docs`
working against a real Databricks workspace, plus a short walkthrough
video of the run and the docs site.

What will be captured:

- `dbt debug` — connection check, all green.
- `dbt run` — all models built, with the row counts per model.
- `dbt test` — every test passing (unique, not_null, relationships,
  accepted_values, and the custom `no_negative_order_totals` test).
- `dbt docs` — the generated documentation site showing the model
  lineage (Bronze sources → staging → intermediate → marts).
- A Databricks SQL query comparing `retail_dbt.fact_sales` with
  Project 02's `retail_lakehouse.fact_sales` — same row count, same
  total revenue.

Status: **run pending** — no Azure subscription was available when
this project was written, so nothing here has run against a real
Databricks workspace yet. See the README ("What was NOT tested live").
