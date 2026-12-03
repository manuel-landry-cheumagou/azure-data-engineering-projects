# Fabric notebook source
# Notebook 02 — Transform Silver (Bronze -> Silver Delta tables)
#
# What it does:
#   Reads the Bronze Delta tables and produces the Silver layer:
#     - silver_dim_product   : deduplicated products (SCD Type 1 MERGE)
#     - silver_dim_customer  : deduplicated customers (SCD Type 1 MERGE)
#     - silver_orders_clean  : orders that pass every validation rule
#     - silver_quarantine_orders : orders that fail validation, with a
#       reason column — bad rows are never silently dropped.
#
# Validation rules (orders must pass ALL of them to be clean):
#   - quantity > 0 and unit_price > 0 and total_amount > 0
#   - total_amount equals quantity * unit_price (rounded to 2 decimals)
#   - order_date is not null
#   - the product and the customer exist in the Silver dims
#     (orphans are quarantined, not dropped)
#   - email looks like an email (customers only — one "@" and a dot
#     after it); a bad email quarantines the customer row, and any
#     order for that customer is quarantined as an orphan.
#
# Before running: attach the lakehouse (Explorer -> Attach a lakehouse ->
# retail_lakehouse) and run notebook 01 first.
#
# Run order: SECOND (02), after 01_lakehouse_ingest, before 03_gold_marts.
# Idempotency: the dims are MERGEd (re-running changes nothing when the
# data is unchanged); orders_clean is rebuilt from Bronze every run, so
# it always reflects the current Bronze tables.

# CELL ----------

# MAGIC %md
# MAGIC # 02 — Transform Silver
# MAGIC
# MAGIC Bronze → cleaned, deduplicated Silver tables. Bad rows go to a
# MAGIC quarantine table with a reason — they are never silently dropped.

# CELL ----------

from pyspark.sql.functions import (
    col, lit, when, abs as spark_abs, round as spark_round, row_number,
    current_timestamp,
)
from pyspark.sql.window import Window

# CELL ----------

# MAGIC %md
# MAGIC ## Deduplicate the dimensions
# MAGIC
# MAGIC A business key must appear once. If a source file ever contains the
# MAGIC same product or customer twice, keep the first row by key and drop
# MAGIC the rest — and say so in the output.

# CELL ----------

def dedupe(df, key_col, label):
    """Keep the first row per business key, report how many were dropped."""
    before = df.count()
    w = Window.partitionBy(key_col).orderBy(lit(1))
    deduped = (
        df.withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )
    after = deduped.count()
    print(f"{label}: {before} rows in, {after} rows kept, {before - after} duplicates dropped")
    return deduped

bronze_products = spark.table("bronze_products")
bronze_customers = spark.table("bronze_customers")
bronze_orders = spark.table("bronze_orders")

dim_product_new = dedupe(bronze_products, "product_id", "products")
dim_customer_new = dedupe(bronze_customers, "customer_id", "customers")

# CELL ----------

# MAGIC %md
# MAGIC ## Validate the dimensions
# MAGIC
# MAGIC Products need a positive price. Customers need an email that looks
# MAGIC like an email. Rows that fail are quarantined — an order for a
# MAGIC quarantined customer becomes an orphan in the next step.

# CELL ----------

dim_product = dim_product_new.filter(col("unit_price") > 0)
bad_products = dim_product_new.filter(
    (col("unit_price").isNull()) | (col("unit_price") <= 0)
)
print(f"products: {dim_product.count()} valid, {bad_products.count()} quarantined (bad price)")

dim_customer = dim_customer_new.filter(
    col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
)
bad_customers = dim_customer_new.filter(
    ~col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
)
print(f"customers: {dim_customer.count()} valid, {bad_customers.count()} quarantined (bad email)")

# CELL ----------

# MAGIC %md
# MAGIC ## MERGE the dims into Silver (SCD Type 1)
# MAGIC
# MAGIC MERGE updates rows whose business key already exists and inserts
# MAGIC new keys. Re-running with unchanged data changes nothing.

# CELL ----------

# Create the Silver dim tables on the first run so MERGE has a target.
spark.sql("""
    CREATE TABLE IF NOT EXISTS silver_dim_product (
        product_id INT, product_name STRING, category STRING,
        unit_price DOUBLE, _ingest_timestamp TIMESTAMP,
        _source_file STRING, _batch_date STRING
    ) USING DELTA
""")
spark.sql("""
    CREATE TABLE IF NOT EXISTS silver_dim_customer (
        customer_id INT, first_name STRING, last_name STRING,
        email STRING, country STRING, signup_date DATE,
        _ingest_timestamp TIMESTAMP, _source_file STRING,
        _batch_date STRING
    ) USING DELTA
""")

dim_product.createOrReplaceTempView("dim_product_new")
dim_customer.createOrReplaceTempView("dim_customer_new")

spark.sql("""
    MERGE INTO silver_dim_product AS t
    USING dim_product_new AS s
    ON t.product_id = s.product_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
spark.sql("""
    MERGE INTO silver_dim_customer AS t
    USING dim_customer_new AS s
    ON t.customer_id = s.customer_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

print(f"silver_dim_product: {spark.table('silver_dim_product').count()} rows")
print(f"silver_dim_customer: {spark.table('silver_dim_customer').count()} rows")

# CELL ----------

# MAGIC %md
# MAGIC ## Validate the orders
# MAGIC
# MAGIC Every order must pass all four checks. Each failed check writes a
# MAGIC human-readable reason into the quarantine table.

# CELL ----------

orders = bronze_orders

validated = (
    orders
    .withColumn(
        "quarantine_reason",
        when(col("quantity").isNull() | (col("quantity") <= 0), lit("quantity must be > 0"))
        .when(col("unit_price").isNull() | (col("unit_price") <= 0), lit("unit_price must be > 0"))
        .when(col("total_amount").isNull() | (col("total_amount") <= 0), lit("total_amount must be > 0"))
        .when(col("order_date").isNull(), lit("order_date is null"))
        .when(
            spark_abs(col("total_amount") - spark_round(col("quantity") * col("unit_price"), 2)) > 0.01,
            lit("total_amount does not equal quantity * unit_price"),
        )
        .when(
            ~col("product_id").isin([r.product_id for r in dim_product.select("product_id").collect()]),
            lit("product_id not in silver_dim_product (orphan)"),
        )
        .when(
            ~col("customer_id").isin([r.customer_id for r in dim_customer.select("customer_id").collect()]),
            lit("customer_id not in silver_dim_customer (orphan)"),
        )
        .otherwise(lit(None).cast("string"))
    )
)

orders_clean = validated.filter(col("quarantine_reason").isNull()).drop("quarantine_reason")
quarantine = validated.filter(col("quarantine_reason").isNotNull())

print(f"orders: {orders.count()} in, {orders_clean.count()} clean, {quarantine.count()} quarantined")

# CELL ----------

# MAGIC %md
# MAGIC ## Write Silver orders + quarantine
# MAGIC
# MAGIC `orders_clean` is rebuilt from Bronze every run, so it always
# MAGIC reflects the current Bronze tables. The quarantine table is
# MAGIC overwritten the same way — it describes the current batch, not
# MAGIC a running history.

# CELL ----------

orders_clean.write.format("delta").mode("overwrite").saveAsTable("silver_orders_clean")
quarantine.write.format("delta").mode("overwrite").saveAsTable("silver_quarantine_orders")

print(f"silver_orders_clean: {spark.table('silver_orders_clean').count()} rows")
print(f"silver_quarantine_orders: {spark.table('silver_quarantine_orders').count()} rows")
if quarantine.count() > 0:
    quarantine.select(
        "order_id", "customer_id", "product_id", "quarantine_reason"
    ).show(truncate=False)

print("Silver transform done.")
