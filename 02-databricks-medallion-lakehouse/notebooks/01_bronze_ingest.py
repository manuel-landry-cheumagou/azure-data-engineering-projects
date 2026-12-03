# Databricks notebook source
# Notebook 01 — Bronze ingest (raw -> Bronze Delta tables)
#
# What it does:
#   Reads the synthetic retail CSVs (products, customers, orders) from the
#   `landing` container in ADLS Gen2 and writes them, unchanged apart from
#   added audit columns, as Delta tables in the Bronze layer.
#
# Bronze rules (the whole point of the layer):
#   - Keep the data exactly as it arrived. No cleaning, no business rules.
#   - Add audit columns so every row can be traced back to its source file:
#       _ingest_timestamp : when this notebook wrote the row
#       _source_file      : the landing file the row came from
#       _batch_date       : the batch (folder) the file came from
#   - Partition by _batch_date so each daily drop is its own partition.
#
# Run order: this notebook runs FIRST (01), before 02_silver_clean.
# Idempotency: mode "full" overwrites the Bronze tables (safe to re-run);
# mode "append" adds only the new batch (used by the incremental demo in 04).
#
# Widgets (set them in the notebook UI, or pass them from a job):
#   storage_account : ADLS Gen2 account name, e.g. stabc123xyz
#   batch_date      : batch folder in landing, YYYY-MM-DD (default: today)
#   load_mode       : "full" (overwrite) or "append" (default: "full")

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 — Bronze ingest
# MAGIC
# MAGIC Raw CSVs from `landing/` → typed Delta tables in `bronze/`, with audit
# MAGIC columns. Nothing is cleaned here — that is the Silver notebook's job.

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage account")
dbutils.widgets.text("batch_date", "", "Batch date (YYYY-MM-DD)")
dbutils.widgets.dropdown("load_mode", "full", ["full", "append"], "Load mode")

storage_account = dbutils.widgets.get("storage_account")
batch_date = dbutils.widgets.get("batch_date")
load_mode = dbutils.widgets.get("load_mode")

assert storage_account, "Set the storage_account widget to your ADLS Gen2 account name."
assert batch_date, "Set the batch_date widget, e.g. 2026-12-02."
assert load_mode in ("full", "append"), "load_mode must be 'full' or 'append'."

# The storage account key lives in Key Vault; the Databricks secret scope
# "lakehouse-kv" is backed by that vault (see the README, Step 2).
account_key = dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", account_key
)

LANDING = f"abfss://landing@{storage_account}.dfs.core.windows.net"
BRONZE = f"abfss://bronze@{storage_account}.dfs.core.windows.net"
DB = "retail_lakehouse"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

print(f"storage_account={storage_account}  batch_date={batch_date}  load_mode={load_mode}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schemas
# MAGIC
# MAGIC Explicit schemas (never inferSchema in a pipeline — a single bad file
# MAGIC can silently change the types of the whole table).

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType, DateType,
)
from pyspark.sql.functions import current_timestamp, input_file_name, lit

products_schema = StructType([
    StructField("product_id", IntegerType(), False),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("unit_price", DoubleType(), True),
])

customers_schema = StructType([
    StructField("customer_id", IntegerType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("country", StringType(), True),
    StructField("signup_date", DateType(), True),
])

orders_schema = StructType([
    StructField("order_id", IntegerType(), False),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("order_date", DateType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest function
# MAGIC
# MAGIC One function for all three files: read the CSV from
# MAGIC `landing/<batch_date>/`, add the three audit columns, write Delta.

# COMMAND ----------

def ingest_csv(file_name, schema, table_name):
    """Read one landing CSV and write it to a Bronze Delta table."""
    source_path = f"{LANDING}/{batch_date}/{file_name}"
    table_path = f"{BRONZE}/{table_name}"

    df = (
        spark.read.format("csv")
        .option("header", "true")
        .schema(schema)
        .load(source_path)
        .withColumn("_ingest_timestamp", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_batch_date", lit(batch_date))
    )

    row_count = df.count()
    (
        df.write.format("delta")
        .mode("overwrite" if load_mode == "full" else "append")
        .option("mergeSchema", "true")
        .partitionBy("_batch_date")
        .option("path", table_path)
        .saveAsTable(f"{DB}.{table_name}")
    )
    print(f"{table_name}: wrote {row_count} rows from {source_path} (mode={load_mode})")
    return row_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the ingest

# COMMAND ----------

counts = {
    "bronze_products": ingest_csv("products.csv", products_schema, "bronze_products"),
    "bronze_customers": ingest_csv("customers.csv", customers_schema, "bronze_customers"),
    "bronze_orders": ingest_csv("orders.csv", orders_schema, "bronze_orders"),
}

print(f"Bronze ingest complete: {counts}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick check
# MAGIC
# MAGIC The next cell shows one row per table. If any table is empty, the
# MAGIC landing files for this batch date are missing — check the folder
# MAGIC name in `landing/` matches the `batch_date` widget.

# COMMAND ----------

for table in ("bronze_products", "bronze_customers", "bronze_orders"):
    print(f"--- {DB}.{table} ---")
    spark.sql(f"SELECT COUNT(*) AS rows FROM {DB}.{table}").show()
    spark.sql(f"SELECT * FROM {DB}.{table} LIMIT 3").show(truncate=False)
