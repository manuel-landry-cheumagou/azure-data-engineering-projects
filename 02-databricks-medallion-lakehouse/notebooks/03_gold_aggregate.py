# Databricks notebook source
# Notebook 03 — Gold aggregate (Silver -> Gold star schema)
#
# What it does:
#   Builds the Gold layer: a star schema for reporting (fact_sales plus
#   dim_product, dim_customer, dim_date) and two ready-to-report aggregate
#   tables (monthly_revenue, top_products).
#
# Gold rules:
#   - Dimensions are SCD Type 1 MERGEs from Silver (same pattern as 02).
#   - fact_sales is append-only and idempotent: only order_ids that are not
#     already in the fact get inserted (anti-join), so re-running the
#     notebook never double-counts revenue.
#   - Aggregates are full recomputes (overwrite) — cheap at this scale and
#     always consistent with the fact table.
#   - dim_date is generated from the fact's own date range, so the calendar
#     always covers exactly the data that exists.
#
# Run order: after 02_silver_clean. Re-run any time after new Silver data.
# Idempotency: safe to re-run; fact rows, revenue, and top products are
# unchanged by a second run with no new data.
#
# Widget:
#   storage_account : ADLS Gen2 account name, e.g. stabc123xyz

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 — Gold aggregate
# MAGIC
# MAGIC Silver → Gold star schema (`fact_sales` + dimensions) and two
# MAGIC reporting aggregates. The fact load is idempotent: only new
# MAGIC `order_id`s are inserted.

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage account")
storage_account = dbutils.widgets.get("storage_account")
assert storage_account, "Set the storage_account widget to your ADLS Gen2 account name."

account_key = dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", account_key
)

DB = "retail_lakehouse"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold dimensions (SCD Type 1, from Silver)
# MAGIC
# MAGIC Gold dims are a clean copy of the Silver dims. Keeping Gold dims
# MAGIC separate from Silver dims means reporting never breaks when Silver
# MAGIC cleaning rules change.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.gold_dim_product (
    product_id INT,
    product_name STRING,
    category STRING,
    unit_price DOUBLE
) USING DELTA
""")
spark.sql(f"""
MERGE INTO {DB}.gold_dim_product AS target
USING {DB}.dim_product AS source
ON target.product_id = source.product_id
WHEN MATCHED AND (
    target.product_name <> source.product_name
    OR target.category <> source.category
    OR target.unit_price <> source.unit_price
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.gold_dim_customer (
    customer_id INT,
    first_name STRING,
    last_name STRING,
    email STRING,
    country STRING,
    signup_date DATE
) USING DELTA
""")
spark.sql(f"""
MERGE INTO {DB}.gold_dim_customer AS target
USING {DB}.dim_customer AS source
ON target.customer_id = source.customer_id
WHEN MATCHED AND (
    target.first_name <> source.first_name
    OR target.last_name <> source.last_name
    OR target.email <> source.email
    OR target.country <> source.country
    OR target.signup_date <> source.signup_date
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

print("gold_dim_product:", spark.table(f"{DB}.gold_dim_product").count(), "rows")
print("gold_dim_customer:", spark.table(f"{DB}.gold_dim_customer").count(), "rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_date
# MAGIC
# MAGIC Generated from the min/max order_date in Silver, so the calendar
# MAGIC always covers the data. Rebuilt (overwrite) on every run.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {DB}.gold_dim_date
USING DELTA
AS
WITH bounds AS (
    SELECT MIN(order_date) AS min_date, MAX(order_date) AS max_date
    FROM {DB}.orders_clean
)
SELECT
    d AS date_key,
    YEAR(d) AS year,
    MONTH(d) AS month,
    DATE_FORMAT(d, 'MMMM') AS month_name,
    QUARTER(d) AS quarter,
    DAYOFWEEK(d) AS day_of_week,
    DATE_FORMAT(d, 'EEEE') AS day_name,
    CASE WHEN DAYOFWEEK(d) IN (1, 7) THEN true ELSE false END AS is_weekend
FROM bounds
LATERAL VIEW explode(sequence(min_date, max_date)) t AS d
""")
print("gold_dim_date:", spark.table(f"{DB}.gold_dim_date").count(), "rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_sales (idempotent insert)
# MAGIC
# MAGIC New fact rows are the Silver orders whose `order_id` is not already
# MAGIC in the fact — an anti-join. Re-running inserts zero rows.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.fact_sales (
    order_id INT,
    customer_id INT,
    product_id INT,
    order_date DATE,
    quantity INT,
    unit_price DOUBLE,
    total_amount DOUBLE
) USING DELTA
""")

new_rows = spark.sql(f"""
SELECT o.order_id, o.customer_id, o.product_id, o.order_date,
       o.quantity, o.unit_price, o.total_amount
FROM {DB}.orders_clean o
LEFT ANTI JOIN {DB}.fact_sales f ON o.order_id = f.order_id
""").count()

spark.sql(f"""
INSERT INTO {DB}.fact_sales
SELECT o.order_id, o.customer_id, o.product_id, o.order_date,
       o.quantity, o.unit_price, o.total_amount
FROM {DB}.orders_clean o
LEFT ANTI JOIN {DB}.fact_sales f ON o.order_id = f.order_id
""")
print(f"fact_sales: inserted {new_rows} new rows, "
      f"{spark.table(f'{DB}.fact_sales').count()} total rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## monthly_revenue (reporting aggregate)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {DB}.gold_monthly_revenue
USING DELTA
AS
SELECT
    YEAR(f.order_date) AS year,
    MONTH(f.order_date) AS month,
    DATE_FORMAT(f.order_date, 'MMMM') AS month_name,
    p.category AS category,
    COUNT(*) AS order_count,
    SUM(f.quantity) AS units_sold,
    ROUND(SUM(f.total_amount), 2) AS revenue,
    ROUND(AVG(f.total_amount), 2) AS avg_order_value
FROM {DB}.fact_sales f
JOIN {DB}.gold_dim_product p ON f.product_id = p.product_id
GROUP BY YEAR(f.order_date), MONTH(f.order_date),
         DATE_FORMAT(f.order_date, 'MMMM'), p.category
""")
print("gold_monthly_revenue:", spark.table(f"{DB}.gold_monthly_revenue").count(), "rows")
spark.sql(f"SELECT * FROM {DB}.gold_monthly_revenue ORDER BY year, month, revenue DESC LIMIT 10").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## top_products (reporting aggregate)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {DB}.gold_top_products
USING DELTA
AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    COUNT(*) AS order_count,
    SUM(f.quantity) AS units_sold,
    ROUND(SUM(f.total_amount), 2) AS revenue
FROM {DB}.fact_sales f
JOIN {DB}.gold_dim_product p ON f.product_id = p.product_id
GROUP BY p.product_id, p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10
""")
print("gold_top_products:", spark.table(f"{DB}.gold_top_products").count(), "rows")
spark.sql(f"SELECT * FROM {DB}.gold_top_products").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold summary

# COMMAND ----------

for table in ("gold_dim_product", "gold_dim_customer", "gold_dim_date",
              "fact_sales", "gold_monthly_revenue", "gold_top_products"):
    n = spark.table(f"{DB}.{table}").count()
    print(f"{DB}.{table}: {n} rows")

total_revenue = spark.sql(
    f"SELECT ROUND(SUM(total_amount), 2) AS revenue FROM {DB}.fact_sales"
).collect()[0]["revenue"]
print(f"Total revenue in fact_sales: {total_revenue}")
