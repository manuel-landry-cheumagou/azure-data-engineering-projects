# Databricks notebook source
# Notebook 02 — Silver clean (Bronze -> Silver)
#
# What it does:
#   Reads the Bronze Delta tables and produces clean, typed, deduplicated
#   Silver tables, plus a quarantine table for rows that fail validation.
#
# Silver rules:
#   - Deduplicate on the business key, keeping the most recently ingested row.
#   - Cast/validate types (the Bronze schema already typed the columns;
#     here we enforce the business rules).
#   - Dimensions are SCD Type 1: a MERGE updates changed attributes and
#     inserts new rows, so re-running the notebook is idempotent.
#   - Rows that fail validation are NOT deleted — they go to
#     silver.quarantine_orders with a reason, so nothing is silently lost.
#   - Every rule prints a count, so the run log is the data-quality report.
#
# Run order: after 01_bronze_ingest, before 03_gold_aggregate.
# Idempotency: all three MERGEs and the orders_clean overwrite are safe to
# re-run; re-running produces the same Silver tables.
#
# Widget:
#   storage_account : ADLS Gen2 account name, e.g. stabc123xyz
#                     (only needed for the secret-scope lookup; Silver reads
#                     Bronze tables, which already point at ADLS)

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 — Silver clean
# MAGIC
# MAGIC Bronze → clean Silver tables. Dimensions use SCD Type 1 MERGEs;
# MAGIC bad order rows go to a quarantine table instead of being dropped.

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage account")
storage_account = dbutils.widgets.get("storage_account")
assert storage_account, "Set the storage_account widget to your ADLS Gen2 account name."

account_key = dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", account_key
)

DB = "retail_lakehouse"

from pyspark.sql.functions import col, row_number, trim, upper, when, lit
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper: dedupe on a business key
# MAGIC
# MAGIC Keep the most recently ingested row per key. Bronze can hold the same
# MAGIC key twice (a file re-delivered, or a product price corrected), and
# MAGIC Silver must have exactly one row per key.

# COMMAND ----------

def dedupe_by_key(df, key_col):
    """Keep the newest row per key (by _ingest_timestamp, then _source_file)."""
    window = Window.partitionBy(key_col).orderBy(
        col("_ingest_timestamp").desc(), col("_source_file").desc()
    )
    return (
        df.withColumn("_rn", row_number().over(window))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_product (SCD Type 1)

# COMMAND ----------

bronze_products = spark.table(f"{DB}.bronze_products")
raw_count = bronze_products.count()

clean_products = (
    dedupe_by_key(bronze_products, "product_id")
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", trim(col("category")))
    .filter(col("product_id").isNotNull())
    .filter(col("product_name").isNotNull() & (col("product_name") != ""))
    .filter(col("unit_price").isNotNull() & (col("unit_price") > 0))
    .select("product_id", "product_name", "category", "unit_price")
)

dropped = raw_count - clean_products.count()
print(f"bronze_products: {raw_count} rows -> {clean_products.count()} clean "
      f"({dropped} dropped: nulls, empty names, or non-positive prices)")
clean_products.createOrReplaceTempView("clean_products")

# SCD Type 1: update attributes that changed, insert new products.
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.dim_product (
    product_id INT,
    product_name STRING,
    category STRING,
    unit_price DOUBLE
) USING DELTA
""")
spark.sql(f"""
MERGE INTO {DB}.dim_product AS target
USING clean_products AS source
ON target.product_id = source.product_id
WHEN MATCHED AND (
    target.product_name <> source.product_name
    OR target.category <> source.category
    OR target.unit_price <> source.unit_price
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
print("dim_product row count:", spark.table(f"{DB}.dim_product").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_customer (SCD Type 1)

# COMMAND ----------

bronze_customers = spark.table(f"{DB}.bronze_customers")
raw_count = bronze_customers.count()

# A simple email sanity check: must contain "@" and a "." after it.
# This is a format check, not a deliverability check.
clean_customers = (
    dedupe_by_key(bronze_customers, "customer_id")
    .withColumn("first_name", trim(col("first_name")))
    .withColumn("last_name", trim(col("last_name")))
    .withColumn("email", trim(col("email")))
    .withColumn("country", trim(col("country")))
    .withColumn(
        "country",
        when(col("country").isNull() | (col("country") == ""), "Unknown")
        .otherwise(col("country")),
    )
    .filter(col("customer_id").isNotNull())
    .filter(col("email").isNotNull())
    .filter(col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$"))
    .select("customer_id", "first_name", "last_name", "email", "country", "signup_date")
)

dropped = raw_count - clean_customers.count()
print(f"bronze_customers: {raw_count} rows -> {clean_customers.count()} clean "
      f"({dropped} dropped: nulls or invalid emails)")
clean_customers.createOrReplaceTempView("clean_customers")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.dim_customer (
    customer_id INT,
    first_name STRING,
    last_name STRING,
    email STRING,
    country STRING,
    signup_date DATE
) USING DELTA
""")
spark.sql(f"""
MERGE INTO {DB}.dim_customer AS target
USING clean_customers AS source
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
print("dim_customer row count:", spark.table(f"{DB}.dim_customer").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## orders_clean + quarantine
# MAGIC
# MAGIC An order is valid only if: quantity and total_amount are positive,
# MAGIC the total matches quantity x unit_price (within one cent of rounding),
# MAGIC and the product and customer both exist in the Silver dimensions.
# MAGIC Anything else goes to `silver.quarantine_orders` with a reason —
# MAGIC it is never silently dropped.

# COMMAND ----------

bronze_orders = spark.table(f"{DB}.bronze_orders")
raw_count = bronze_orders.count()

deduped_orders = dedupe_by_key(bronze_orders, "order_id")
dupes = raw_count - deduped_orders.count()
print(f"bronze_orders: {raw_count} rows, {dupes} duplicate order_ids removed")

dim_product_ids = spark.table(f"{DB}.dim_product").select("product_id").distinct()
dim_customer_ids = spark.table(f"{DB}.dim_customer").select("customer_id").distinct()

flagged = (
    deduped_orders
    .join(dim_product_ids, "product_id", "left_anti")
    .withColumn("_quarantine_reason", lit("unknown product_id"))
    .unionByName(
        deduped_orders.join(dim_customer_ids, "customer_id", "left_anti")
        .withColumn("_quarantine_reason", lit("unknown customer_id")),
        allowMissingColumns=True,
    )
    .unionByName(
        deduped_orders.filter(
            (col("quantity").isNull()) | (col("quantity") <= 0)
            | (col("total_amount").isNull()) | (col("total_amount") <= 0)
        ).withColumn("_quarantine_reason", lit("non-positive quantity or amount")),
        allowMissingColumns=True,
    )
    .unionByName(
        deduped_orders.filter(
            (col("total_amount") - col("quantity") * col("unit_price")).isNull()
            | ((col("total_amount") - col("quantity") * col("unit_price")).between(-0.01, 0.01) == False)
        ).withColumn("_quarantine_reason", lit("total_amount != quantity * unit_price")),
        allowMissingColumns=True,
    )
    .select(
        "order_id", "customer_id", "product_id", "order_date", "quantity",
        "unit_price", "total_amount", "_quarantine_reason",
    )
)

# Valid orders = deduped orders minus every quarantined order_id.
valid_orders = (
    deduped_orders.join(flagged.select("order_id"), "order_id", "left_anti")
    .select("order_id", "customer_id", "product_id", "order_date",
            "quantity", "unit_price", "total_amount")
)

# Silver orders_clean is a full recompute from Bronze each run, so a
# re-run (or a corrected source file) converges to the same table.
silver_path = f"abfss://silver@{storage_account}.dfs.core.windows.net/orders_clean"
(
    valid_orders.write.format("delta")
    .mode("overwrite")
    .option("path", silver_path)
    .saveAsTable(f"{DB}.orders_clean")
)

quarantine_path = f"abfss://silver@{storage_account}.dfs.core.windows.net/quarantine_orders"
(
    flagged.write.format("delta")
    .mode("overwrite")
    .option("path", quarantine_path)
    .saveAsTable(f"{DB}.quarantine_orders")
)

print(f"orders_clean: {valid_orders.count()} rows")
print(f"quarantine_orders: {flagged.count()} rows")
if flagged.count() > 0:
    flagged.groupBy("_quarantine_reason").count().show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver summary

# COMMAND ----------

for table in ("dim_product", "dim_customer", "orders_clean", "quarantine_orders"):
    n = spark.table(f"{DB}.{table}").count()
    print(f"{DB}.{table}: {n} rows")
