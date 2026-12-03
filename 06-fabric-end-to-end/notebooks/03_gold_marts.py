# Fabric notebook source
# Notebook 03 — Gold marts (Silver -> Gold star schema + aggregates)
#
# What it does:
#   Builds the Gold layer from the Silver tables:
#     - gold_dim_product   : product dimension (from silver_dim_product)
#     - gold_dim_customer  : customer dimension (from silver_dim_customer)
#     - gold_dim_date      : date dimension, generated from the fact's
#       date range (one row per day)
#     - gold_fact_sales    : one row per clean order, with surrogate
#       keys (product_key, customer_key, date_key)
#     - gold_monthly_revenue : revenue + order count per month
#     - gold_top_products  : top 10 products by revenue
#
# These are the tables the semantic model (Step 7) and the Warehouse
# (Step 6) are built on.
#
# Before running: attach the lakehouse (Explorer -> Attach a lakehouse ->
# retail_lakehouse) and run notebooks 01 and 02 first.
#
# Run order: THIRD (03), after 02_transform_silver.
# Idempotency: the dims are rebuilt from Silver every run; the fact is
# inserted with an anti-join on order_id, so re-running inserts zero
# new rows; the aggregates are rebuilt every run.

# CELL ----------

# MAGIC %md
# MAGIC # 03 — Gold marts
# MAGIC
# MAGIC Silver → a star schema plus two reporting aggregates. These are the
# MAGIC tables the semantic model and the report are built on.

# CELL ----------

from pyspark.sql.functions import (
    col, lit, when, date_format, year, month, dayofmonth, dayofweek,
    quarter, concat, lpad, sum as spark_sum, count as spark_count,
    avg as spark_avg, row_number, monotonically_increasing_id,
)
from pyspark.sql.window import Window

# CELL ----------

# MAGIC %md
# MAGIC ## Gold dimensions
# MAGIC
# MAGIC Surrogate keys are assigned in a stable order (by business key), so
# MAGIC a rebuild produces the same keys for the same data.

# CELL ----------

dim_product = (
    spark.table("silver_dim_product")
    .select("product_id", "product_name", "category", "unit_price")
    .withColumn(
        "product_key",
        row_number().over(Window.orderBy("product_id")),
    )
    .select("product_key", "product_id", "product_name", "category", "unit_price")
)

dim_customer = (
    spark.table("silver_dim_customer")
    .select("customer_id", "first_name", "last_name", "email", "country", "signup_date")
    .withColumn(
        "customer_key",
        row_number().over(Window.orderBy("customer_id")),
    )
    .select(
        "customer_key", "customer_id", "first_name", "last_name",
        "email", "country", "signup_date",
    )
)

dim_product.write.format("delta").mode("overwrite").saveAsTable("gold_dim_product")
dim_customer.write.format("delta").mode("overwrite").saveAsTable("gold_dim_customer")

print(f"gold_dim_product: {spark.table('gold_dim_product').count()} rows")
print(f"gold_dim_customer: {spark.table('gold_dim_customer').count()} rows")

# CELL ----------

# MAGIC %md
# MAGIC ## Gold fact (idempotent insert)
# MAGIC
# MAGIC The fact is built by joining the clean orders to the Gold dims.
# MAGIC Orders whose product or customer is missing from the dims are
# MAGIC skipped here — they were already quarantined as orphans by
# MAGIC notebook 02, so a mismatch here means the Silver tables are stale
# MAGIC (re-run notebook 02). The anti-join on `order_id` makes the insert
# MAGIC idempotent: re-running this notebook inserts zero new rows.

# CELL ----------

orders_clean = spark.table("silver_orders_clean")

fact_new = (
    orders_clean.alias("o")
    .join(dim_product.alias("p"), col("o.product_id") == col("p.product_id"), "inner")
    .join(dim_customer.alias("c"), col("o.customer_id") == col("c.customer_id"), "inner")
    .select(
        col("o.order_id"),
        col("p.product_key"),
        col("c.customer_key"),
        date_format(col("o.order_date"), "yyyyMMdd").cast("int").alias("date_key"),
        col("o.order_date"),
        col("o.quantity"),
        col("o.unit_price"),
        col("o.total_amount"),
    )
)

# Create the fact table on the first run so the anti-join has a target.
spark.sql("""
    CREATE TABLE IF NOT EXISTS gold_fact_sales (
        order_id INT, product_key INT, customer_key INT, date_key INT,
        order_date DATE, quantity INT, unit_price DOUBLE,
        total_amount DOUBLE
    ) USING DELTA
""")

fact_existing = spark.table("gold_fact_sales")
to_insert = fact_new.join(
    fact_existing.select("order_id"), on="order_id", how="left_anti"
)

inserted = to_insert.count()
print(f"new fact rows to insert: {inserted} (skipped {fact_new.count() - inserted} already-loaded rows)")
to_insert.write.format("delta").mode("append").saveAsTable("gold_fact_sales")

print(f"gold_fact_sales: {spark.table('gold_fact_sales').count()} rows total")

# CELL ----------

# MAGIC %md
# MAGIC ## Gold date dimension
# MAGIC
# MAGIC One row per day from the earliest to the latest order date, with
# MAGIC the calendar attributes the report groups by. Rebuilt every run
# MAGIC from the fact, so it always covers exactly the data that exists.

# CELL ----------

fact = spark.table("gold_fact_sales")

date_range = fact.agg(
    {"order_date": "min"}
).collect()[0][0], fact.agg({"order_date": "max"}).collect()[0][0]
min_date, max_date = date_range
print(f"date range in fact: {min_date} to {max_date}")

dates = spark.sql(f"""
    SELECT explode(sequence(to_date('{min_date}'), to_date('{max_date}'), interval 1 day)) AS order_date
""")

dim_date = (
    dates
    .withColumn("date_key", date_format(col("order_date"), "yyyyMMdd").cast("int"))
    .withColumn("year", year(col("order_date")))
    .withColumn("quarter", quarter(col("order_date")))
    .withColumn("month", month(col("order_date")))
    .withColumn("month_name", date_format(col("order_date"), "MMMM"))
    .withColumn("day", dayofmonth(col("order_date")))
    .withColumn("day_of_week", dayofweek(col("order_date")))
    .select(
        "date_key", "order_date", "year", "quarter", "month",
        "month_name", "day", "day_of_week",
    )
)

dim_date.write.format("delta").mode("overwrite").saveAsTable("gold_dim_date")
print(f"gold_dim_date: {spark.table('gold_dim_date').count()} rows")

# CELL ----------

# MAGIC %md
# MAGIC ## Reporting aggregates
# MAGIC
# MAGIC Rebuilt from the fact every run, so they always agree with it.

# CELL ----------

monthly_revenue = (
    fact
    .withColumn("year_month", date_format(col("order_date"), "yyyy-MM"))
    .groupBy("year_month")
    .agg(
        spark_sum("total_amount").alias("revenue"),
        spark_count("order_id").alias("order_count"),
        spark_sum("quantity").alias("total_quantity"),
    )
    .withColumn(
        "average_order_value",
        col("revenue") / col("order_count"),
    )
    .orderBy("year_month")
)

top_products = (
    fact.alias("f")
    .join(dim_product.alias("p"), col("f.product_key") == col("p.product_key"), "inner")
    .groupBy("p.product_name", "p.category")
    .agg(
        spark_sum("f.total_amount").alias("revenue"),
        spark_count("f.order_id").alias("order_count"),
        spark_sum("f.quantity").alias("total_quantity"),
    )
    .orderBy(col("revenue").desc())
    .limit(10)
)

monthly_revenue.write.format("delta").mode("overwrite").saveAsTable("gold_monthly_revenue")
top_products.write.format("delta").mode("overwrite").saveAsTable("gold_top_products")

print(f"gold_monthly_revenue: {spark.table('gold_monthly_revenue').count()} rows")
print(f"gold_top_products: {spark.table('gold_top_products').count()} rows")

# CELL ----------

# MAGIC %md
# MAGIC ## Reconciliation check
# MAGIC
# MAGIC The fact's revenue must equal the Silver orders' revenue exactly.
# MAGIC If it does not, stop here — the fact is wrong, and the semantic
# MAGIC model in Step 7 would be built on wrong numbers.

# CELL ----------

fact_revenue = fact.agg(spark_sum("total_amount")).collect()[0][0]
silver_revenue = orders_clean.agg(spark_sum("total_amount")).collect()[0][0]
print(f"fact revenue:   {fact_revenue}")
print(f"silver revenue: {silver_revenue}")
assert abs(fact_revenue - silver_revenue) < 0.01, (
    f"RECONCILIATION FAILED: fact {fact_revenue} != silver {silver_revenue}"
)
print("Reconciliation passed — Gold marts done.")
