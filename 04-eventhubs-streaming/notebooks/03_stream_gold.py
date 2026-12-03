# Databricks notebook source
# Notebook 03 — Streaming Gold aggregates (Silver -> Gold Delta)
#
# What it does:
#   Turns the clean Silver order stream into Gold reporting tables
#   that update as events arrive:
#     gold_revenue_per_minute — revenue + order count per 1-minute
#       window (append mode, emitted when the window closes).
#     gold_revenue_per_hour   — same, per 1-hour window.
#     gold_top_products       — running revenue + orders per product,
#       upserted with MERGE (so the table always holds the latest
#       totals, not one row per micro-batch).
#
# Why two different patterns:
#   Windowed aggregation with a watermark is the textbook streaming
#   aggregate: append mode emits each window once, when the watermark
#   passes the end of the window. That is perfect for revenue-per-minute.
#   Top products is different — it is a running total, not a window,
#   so it needs "complete" results. Delta sinks cannot take complete
#   mode, so the top-products query uses foreachBatch + MERGE instead:
#   each micro-batch's per-product totals are merged into the Gold
#   table (insert new products, add to existing totals).
#
# Watermark + late data:
#   Both windowed queries watermark order_timestamp by 10 minutes.
#   An event arriving more than 10 minutes late (by its own event
#   time) is dropped from the windowed aggregates — the same rule as
#   notebook 02, so the layers agree on what "late" means. The event
#   still exists in Bronze and Silver; only the Gold aggregates skip it.
#
# Run order: run AFTER notebook 02 has rows in Silver. Keep 01 and 02
# running while 03 runs — 03 reads Silver as a stream, so new events
#   flow through automatically.
#
# Widgets:
#   storage_account : ADLS Gen2 account name, e.g. stabc123xyz
#   trigger_interval: micro-batch interval, e.g. "30 seconds"

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 — Streaming Gold aggregates
# MAGIC
# MAGIC Clean Silver stream → revenue per minute, revenue per hour, and
# MAGIC a running top-products table in `gold/`.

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

SILVER = f"abfss://silver@{storage_account}.dfs.core.windows.net"
GOLD = f"abfss://gold@{storage_account}.dfs.core.windows.net"
CHECKPOINTS = f"abfss://checkpoints@{storage_account}.dfs.core.windows.net"
DB = "retail_streaming"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

print(f"storage_account={storage_account}  trigger={trigger_interval}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The Silver stream, shared by all three queries
# MAGIC
# MAGIC One readStream, three writeStreams. Each query has its own
# MAGIC checkpoint, so they track progress independently — stopping one
# MAGIC does not affect the others.

# COMMAND ----------

from pyspark.sql.functions import col, window, sum as spark_sum, count as spark_count

silver_stream = (
    spark.readStream.format("delta")
    .load(f"{SILVER}/orders_clean_stream")
    .withWatermark("order_timestamp", "10 minutes")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Revenue per minute (windowed, append mode)
# MAGIC
# MAGIC One row per 1-minute window, emitted when the watermark passes
# MAGIC the window end. `window_start` / `window_end` are the window
# MAGIC bounds in event time; `revenue` is the orders' total_amount
# MAGIC summed over the window; `orders` is the order count.

# COMMAND ----------

revenue_per_minute = (
    silver_stream
    .groupBy(window(col("order_timestamp"), "1 minute"))
    .agg(
        spark_sum("total_amount").alias("revenue"),
        spark_count("order_id").alias("orders"),
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("revenue"),
        col("orders"),
    )
)

q_minute = (
    revenue_per_minute.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/gold_revenue_per_minute")
    .option("path", f"{GOLD}/gold_revenue_per_minute")
    .queryName("gold_revenue_per_minute")
    .trigger(processingTime=trigger_interval)
    .toTable(f"{DB}.gold_revenue_per_minute")
)

print("Query started: gold_revenue_per_minute (1-minute windows, append mode).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Revenue per hour (windowed, append mode)
# MAGIC
# MAGIC Same pattern, 1-hour windows. A dashboard can read this table
# MAGIC directly for an hourly revenue chart that updates as events land.

# COMMAND ----------

revenue_per_hour = (
    silver_stream
    .groupBy(window(col("order_timestamp"), "1 hour"))
    .agg(
        spark_sum("total_amount").alias("revenue"),
        spark_count("order_id").alias("orders"),
    )
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("revenue"),
        col("orders"),
    )
)

q_hour = (
    revenue_per_hour.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/gold_revenue_per_hour")
    .option("path", f"{GOLD}/gold_revenue_per_hour")
    .queryName("gold_revenue_per_hour")
    .trigger(processingTime=trigger_interval)
    .toTable(f"{DB}.gold_revenue_per_hour")
)

print("Query started: gold_revenue_per_hour (1-hour windows, append mode).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top products (foreachBatch + MERGE)
# MAGIC
# MAGIC Each micro-batch computes its own per-product totals; the MERGE
# MAGIC adds them to the running totals in `gold_top_products`. New
# MAGIC products are inserted, existing ones get their revenue and
# MAGIC order counts increased. The table always holds one row per
# MAGIC product with the totals so far — exactly what a "top 10" report
# MAGIC wants to read.
# MAGIC
# MAGIC This is also the pattern to reuse whenever a Gold table needs
# MAGIC upserts from a stream (it is the streaming version of the
# MAGIC SCD Type 1 MERGE from Project 02).

# COMMAND ----------

from delta.tables import DeltaTable


def merge_top_products(batch_df, batch_id):
    totals = (
        batch_df.groupBy("product_id", "product_name", "category")
        .agg(
            spark_sum("total_amount").alias("batch_revenue"),
            spark_count("order_id").alias("batch_orders"),
        )
    )
    if totals.count() == 0:
        print(f"Micro-batch {batch_id}: no orders, nothing to merge.")
        return

    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {DB}.gold_top_products "
        f"USING DELTA LOCATION '{GOLD}/gold_top_products'"
    )
    table = DeltaTable.forName(spark, f"{DB}.gold_top_products")
    (
        table.alias("target")
        .merge(
            totals.alias("source"),
            "target.product_id = source.product_id",
        )
        .whenMatchedUpdate(
            set={
                "revenue": "target.revenue + source.batch_revenue",
                "orders": "target.orders + source.batch_orders",
                "last_updated": "current_timestamp()",
            }
        )
        .whenNotMatchedInsert(
            values={
                "product_id": "source.product_id",
                "product_name": "source.product_name",
                "category": "source.category",
                "revenue": "source.batch_revenue",
                "orders": "source.batch_orders",
                "last_updated": "current_timestamp()",
            }
        )
        .execute()
    )
    print(f"Micro-batch {batch_id}: merged top-product totals for "
          f"{totals.count()} products.")


q_top = (
    silver_stream.writeStream
    .foreachBatch(merge_top_products)
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/gold_top_products")
    .queryName("gold_top_products")
    .trigger(processingTime=trigger_interval)
    .start()
)

print(
    "Query started: gold_top_products (foreachBatch + MERGE). "
    "Stop all three queries with q_minute.stop(), q_hour.stop(), "
    "q_top.stop() — or from the Streaming tab."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick check
# MAGIC
# MAGIC Reads are fine while the queries run. Revenue per minute only
# MAGIC shows a window after the watermark passes it (about 10 minutes
# MAGIC after the window ends, with the default watermark) — so a
# MAGIC just-arrived event does not appear in `gold_revenue_per_minute`
# MAGIC immediately. `gold_top_products` updates every micro-batch, so
# MAGIC it is the table to watch for live movement.

# COMMAND ----------

# spark.sql(f"SELECT * FROM {DB}.gold_top_products ORDER BY revenue DESC LIMIT 10").show(truncate=False)
# spark.sql(f"SELECT COUNT(*) AS closed_windows FROM {DB}.gold_revenue_per_minute").show()
# spark.sql(f"SELECT * FROM {DB}.gold_revenue_per_minute ORDER BY window_start DESC LIMIT 5").show(truncate=False)
