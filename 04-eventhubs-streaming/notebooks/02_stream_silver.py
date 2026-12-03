# Databricks notebook source
# Notebook 02 — Streaming Silver clean (Bronze -> Silver Delta)
#
# What it does:
#   Streams the Bronze order events into Silver: deduplicates on
#   order_id, validates each order, appends the clean ones to
#   silver.orders_clean_stream, and sends the bad ones to
#   silver.quarantine_orders_stream with a reason — instead of silently
#   dropping them. The product and customer dimensions are loaded once
#   from the static reference CSVs (produced by
#   producer/produce_events.py --reference-dir) and MERGEd into Silver
#   (SCD Type 1) before the stream starts.
#
# Why foreachBatch:
#   A streaming query can only append to a Delta sink. Splitting one
#   micro-batch into "clean" and "quarantine" rows, and joining orders
#   against the static dimension tables, needs full batch DataFrame
#   semantics — foreachBatch gives you exactly that, once per
#   micro-batch. Combined with the checkpoint, each micro-batch is
#   processed exactly once: if the notebook restarts, the checkpoint
#   resumes from the last committed micro-batch.
#
# Dedupe + watermark:
#   dropDuplicates(["order_id"]) with a 10-minute watermark on
#   order_timestamp. The watermark bounds the state Spark keeps for
#   dedupe: an event arriving more than 10 minutes late (by its own
#   order_timestamp) is dropped by the watermark, not re-processed.
#   Duplicates inside the watermark window are removed by dedupe.
#
# Validation rules (same as Project 02, applied per event):
#   - quantity > 0 and unit_price > 0
#   - total_amount == quantity * unit_price (within 1 cent of rounding)
#   - product_id exists in the Silver product dimension
#   - customer_id exists in the Silver customer dimension
#   Orders failing any rule go to quarantine with the rule name as the
#   reason. The producer only makes valid orders, so quarantine stays
#   empty in the normal demo — it is proven by the rules, not by data.
#   (To see it work, send one hand-made bad event: see README, Step 7.)
#
# Run order: run AFTER notebook 01 has rows in Bronze. Keep 01 running
# while 02 runs — 02 reads Bronze as a stream, so new events flow
# through automatically.
#
# Widgets:
#   storage_account : ADLS Gen2 account name, e.g. stabc123xyz
#   trigger_interval: micro-batch interval, e.g. "30 seconds"

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 — Streaming Silver clean
# MAGIC
# MAGIC Bronze stream → clean Silver orders + quarantine, dimensions
# MAGIC upserted from the static reference CSVs.

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage account")
dbutils.widgets.text("trigger_interval", "30 seconds", "Micro-batch interval")

storage_account = dbutils.widgets.get("storage_account")
trigger_interval = dbutils.widgets.get("trigger_interval")

assert storage_account, "Set the storage_account widget to your ADLS Gen2 account name."

account_key = dbutils.secrets.get(scope="streaming-kv", key="adls-account-key")
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", account_key
)

LANDING = f"abfss://landing@{storage_account}.dfs.core.windows.net"
BRONZE = f"abfss://bronze@{storage_account}.dfs.core.windows.net"
SILVER = f"abfss://silver@{storage_account}.dfs.core.windows.net"
CHECKPOINTS = f"abfss://checkpoints@{storage_account}.dfs.core.windows.net"
DB = "retail_streaming"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

print(f"storage_account={storage_account}  trigger={trigger_interval}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensions first (batch step)
# MAGIC
# MAGIC The stream carries orders only — products and customers change
# MAGIC slowly, so they come from the reference CSVs the producer wrote
# MAGIC (`products.csv`, `customers.csv`, uploaded to `landing/` in
# MAGIC README Step 5). They are MERGEd into Silver once, before the
# MAGIC stream starts, so the foreachBatch below can join against them.
# MAGIC Re-running this cell re-MERGEs the same rows (SCD Type 1: the
# MAGIC latest value wins, no duplicates).

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType, DateType,
)
from delta.tables import DeltaTable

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


def merge_dim(df, table_name, key):
    """SCD Type 1 MERGE: insert new keys, update changed rows."""
    table_path = f"{SILVER}/{table_name}"
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {DB}.{table_name} "
        f"USING DELTA LOCATION '{table_path}'"
    )
    table = DeltaTable.forName(spark, f"{DB}.{table_name}")
    columns = [c for c in df.columns if c != key]
    set_clause = {c: f"source.{c}" for c in columns}
    (
        table.alias("target")
        .merge(df.alias("source"), f"target.{key} = source.{key}")
        .whenMatchedUpdate(set=set_clause)
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"{table_name}: MERGE complete.")


products_df = (
    spark.read.format("csv").option("header", "true")
    .schema(products_schema).load(f"{LANDING}/reference/products.csv")
)
customers_df = (
    spark.read.format("csv").option("header", "true")
    .schema(customers_schema).load(f"{LANDING}/reference/customers.csv")
)
merge_dim(products_df, "dim_product", "product_id")
merge_dim(customers_df, "dim_customer", "customer_id")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The streaming query
# MAGIC
# MAGIC Read Bronze as a stream, watermark 10 minutes on the event time,
# MAGIC dedupe on `order_id`, then hand each micro-batch to
# MAGIC `process_batch`, which validates and splits it.

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, lit, abs as spark_abs

bronze_stream = (
    spark.readStream.format("delta")
    .load(f"{BRONZE}/bronze_orders_stream")
    .withWatermark("order_timestamp", "10 minutes")
    .dropDuplicates(["order_id"])
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### process_batch — one micro-batch at a time
# MAGIC
# MAGIC Runs inside the streaming query, once per micro-batch, with a
# MAGIC plain batch DataFrame — so joins, MERGE, and two different sinks
# MAGIC are all legal here. The checkpoint records the micro-batch as
# MAGIC done only after this function returns, which is what makes the
# MAGIC whole thing effectively-once.

# COMMAND ----------

# The dimension tables are read fresh inside the function so a
# dimension change between micro-batches is picked up.
def process_batch(batch_df, batch_id):
    print(f"Micro-batch {batch_id}: {batch_df.count()} rows from Bronze.")

    dims_product = spark.table(f"{DB}.dim_product").select("product_id")
    dims_customer = spark.table(f"{DB}.dim_customer").select("customer_id")

    joined = (
        batch_df.alias("o")
        .join(dims_product.alias("p"), on="product_id", how="left")
        .join(dims_customer.alias("c"), on="customer_id", how="left")
        .select(
            "o.*",
            col("p.product_id").isNotNull().alias("product_exists"),
            col("c.customer_id").isNotNull().alias("customer_exists"),
        )
    )

    # One reason column: the first rule the row breaks, or NULL if clean.
    # total_amount is compared with 1 cent of tolerance for float rounding.
    from pyspark.sql.functions import when
    validated = joined.withColumn(
        "quarantine_reason",
        when(col("quantity") <= 0, lit("quantity_not_positive"))
        .when(col("unit_price") <= 0, lit("unit_price_not_positive"))
        .when(
            spark_abs(col("total_amount") - col("quantity") * col("unit_price")) > 0.01,
            lit("total_does_not_reconcile"),
        )
        .when(~col("product_exists"), lit("unknown_product"))
        .when(~col("customer_exists"), lit("unknown_customer"))
        .otherwise(lit(None).cast("string")),
    )

    clean = (
        validated.filter(col("quarantine_reason").isNull())
        .drop("product_exists", "customer_exists", "quarantine_reason")
        .withColumn("_silver_timestamp", current_timestamp())
    )
    quarantined = (
        validated.filter(col("quarantine_reason").isNotNull())
        .drop("product_exists", "customer_exists")
        .withColumn("_silver_timestamp", current_timestamp())
    )

    # Ensure the target tables exist before the first append.
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {DB}.orders_clean_stream "
        f"USING DELTA LOCATION '{SILVER}/orders_clean_stream'"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {DB}.quarantine_orders_stream "
        f"USING DELTA LOCATION '{SILVER}/quarantine_orders_stream'"
    )

    clean_count = clean.count()
    quarantine_count = quarantined.count()
    if clean_count > 0:
        clean.write.format("delta").mode("append").saveAsTable(f"{DB}.orders_clean_stream")
    if quarantine_count > 0:
        quarantined.write.format("delta").mode("append").saveAsTable(f"{DB}.quarantine_orders_stream")
    print(f"Micro-batch {batch_id}: {clean_count} clean, {quarantine_count} quarantined.")


query = (
    bronze_stream.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/silver_orders_stream")
    .queryName("silver_orders_stream")
    .trigger(processingTime=trigger_interval)
    .start()
)

print(
    f"Streaming query started (name=silver_orders_stream, trigger={trigger_interval}). "
    f"Clean orders land in {DB}.orders_clean_stream, bad ones in "
    f"{DB}.quarantine_orders_stream. Stop it with query.stop() or from "
    f"the Streaming tab."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick check
# MAGIC
# MAGIC Reads are fine while the query runs — only writes are locked.
# MAGIC Expect `orders_clean_stream` to grow as the producer sends
# MAGIC events, and `quarantine_orders_stream` to stay at 0 rows unless
# MAGIC a bad event was sent on purpose.

# COMMAND ----------

# spark.sql(f"SELECT COUNT(*) AS clean_rows FROM {DB}.orders_clean_stream").show()
# spark.sql(f"SELECT COUNT(*) AS quarantined_rows FROM {DB}.quarantine_orders_stream").show()
# spark.sql(f"SELECT quarantine_reason, COUNT(*) AS rows FROM {DB}.quarantine_orders_stream GROUP BY quarantine_reason").show()
