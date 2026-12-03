# Fabric notebook source
# Notebook 01 — Lakehouse ingest (raw CSVs -> Bronze Delta tables)
#
# What it does:
#   Reads the synthetic retail CSVs (products, customers, orders) from the
#   lakehouse `Files/landing/<batch-date>/` folder and writes them,
#   unchanged apart from added audit columns, as Delta tables in the
#   lakehouse (`bronze_products`, `bronze_customers`, `bronze_orders`).
#
# Bronze rules (the whole point of the layer):
#   - Keep the data exactly as it arrived. No cleaning, no business rules.
#   - Add audit columns so every row can be traced back to its source file:
#       _ingest_timestamp : when this notebook wrote the row
#       _source_file      : the landing file the row came from
#       _batch_date       : the batch (folder) the file came from
#   - Partition by _batch_date so each daily drop is its own partition.
#
# Before running: attach the lakehouse (Explorer -> Attach a lakehouse ->
# retail_lakehouse). The `Files/...` paths below resolve against the
# attached default lakehouse, and saveAsTable writes into it.
#
# Run order: this notebook runs FIRST (01), before 02_transform_silver.
# Idempotency: LOAD_MODE "full" overwrites the Bronze tables (safe to
# re-run); "append" adds only the new batch.
#
# Settings — edit these two values at the top of the notebook:
#   BATCH_DATE : batch folder in Files/landing, YYYY-MM-DD
#   LOAD_MODE  : "full" (overwrite) or "append"

# CELL ----------

# MAGIC %md
# MAGIC # 01 — Lakehouse ingest
# MAGIC
# MAGIC Raw CSVs from `Files/landing/` → typed Delta tables in the lakehouse,
# MAGIC with audit columns. Nothing is cleaned here — that is the Silver
# MAGIC notebook's job.

# CELL ----------

# --- Settings: edit these two values before running -------------------------
BATCH_DATE = "2026-12-02"   # folder under Files/landing/, YYYY-MM-DD
LOAD_MODE = "full"          # "full" (overwrite) or "append"

assert BATCH_DATE, "Set BATCH_DATE to the batch folder, e.g. 2026-12-02."
assert LOAD_MODE in ("full", "append"), "LOAD_MODE must be 'full' or 'append'."

LANDING = f"Files/landing/{BATCH_DATE}"

# The landing folder must exist — list it first so a typo fails fast
# with a clear error instead of an empty read.
print(f"batch_date={BATCH_DATE}  load_mode={LOAD_MODE}")
print("Landing folder contents:")
for f in mssparkutils.fs.ls(LANDING):
    print(f"  {f.name}  ({f.size} bytes)")

# CELL ----------

# MAGIC %md
# MAGIC ## Schemas
# MAGIC
# MAGIC Explicit schemas (never inferSchema in a pipeline — a single bad file
# MAGIC can silently change the types of the whole table).

# CELL ----------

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

# CELL ----------

# MAGIC %md
# MAGIC ## Read the CSVs and add audit columns

# CELL ----------

def read_with_audit(path, schema):
    """Read one landing CSV and add the three Bronze audit columns."""
    return (
        spark.read.format("csv")
        .option("header", "true")
        .schema(schema)
        .load(path)
        .withColumn("_ingest_timestamp", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_batch_date", lit(BATCH_DATE))
    )

bronze_products = read_with_audit(f"{LANDING}/products.csv", products_schema)
bronze_customers = read_with_audit(f"{LANDING}/customers.csv", customers_schema)
bronze_orders = read_with_audit(f"{LANDING}/orders.csv", orders_schema)

for name, df in [
    ("products", bronze_products),
    ("customers", bronze_customers),
    ("orders", bronze_orders),
]:
    print(f"{name}: {df.count()} rows")

# CELL ----------

# MAGIC %md
# MAGIC ## Write the Bronze Delta tables
# MAGIC
# MAGIC Partitioned by `_batch_date`, so each daily drop is its own
# MAGIC partition and an `append` load never rewrites yesterday's data.

# CELL ----------

def write_bronze(df, table_name):
    (
        df.write.format("delta")
        .mode("overwrite" if LOAD_MODE == "full" else "append")
        .partitionBy("_batch_date")
        .saveAsTable(table_name)
    )
    print(f"wrote {table_name}: {spark.table(table_name).count()} rows")

write_bronze(bronze_products, "bronze_products")
write_bronze(bronze_customers, "bronze_customers")
write_bronze(bronze_orders, "bronze_orders")

print("Bronze ingest done.")
