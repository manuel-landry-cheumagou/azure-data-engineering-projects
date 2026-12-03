# Databricks notebook source
# Notebook 01 — Streaming Bronze ingest (Event Hubs -> Bronze Delta)
#
# What it does:
#   Reads the live order-event stream from Azure Event Hubs with
#   Structured Streaming and writes it, unchanged apart from added
#   audit columns, as a Delta table in the Bronze layer.
#
# Bronze rules (same as Project 02 — the whole point of the layer):
#   - Keep the data exactly as it arrived. No cleaning, no business rules.
#   - Add audit columns so every row can be traced back to its source:
#       _ingest_timestamp    : when this query wrote the row
#       _event_enqueued_time : when Event Hubs received the event
#       _partition           : the Event Hubs partition the event came from
#       _offset              : the event's offset in its partition
#       _event_id            : the producer's event id (dedupe key downstream)
#   - Never re-read history by accident: the starting position is a
#     widget, and the checkpoint location is what makes a restart
#     resume instead of replaying.
#
# Run order: this notebook runs FIRST (01) and keeps running while the
# producer sends events. Start 02 and 03 only after Bronze has rows.
#
# Trigger modes (the `run_mode` widget):
#   "continuous" — a micro-batch every `trigger_interval` (default
#     "30 seconds") for as long as the query runs. This is the live demo.
#   "once"       — trigger(availableNow=True): process everything
#     currently in the hub, then stop by itself. Use it to catch up
#     after the producer finished, or to test without a live feed.
#
# Exactly-once: Delta + a checkpoint location gives effectively-once
# delivery — a restart replays from the checkpoint, never from scratch.
#
# Widgets (set them in the notebook UI, or pass them from a job):
#   storage_account   : ADLS Gen2 account name, e.g. stabc123xyz
#   eventhub_namespace: Event Hubs namespace, e.g. ehn-streaming-dev
#   event_hub_name    : event hub name, e.g. orders
#   run_mode          : "continuous" or "once" (default: "continuous")
#   trigger_interval  : micro-batch interval, e.g. "30 seconds"
#   starting_position : "earliest" (replay everything) or "latest"
#                       (only new events) — only used on a FRESH
#                       checkpoint; afterwards the checkpoint wins.

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 — Streaming Bronze ingest
# MAGIC
# MAGIC Live order events from Event Hubs → raw Delta table in `bronze/`.
# MAGIC Nothing is cleaned here — that is the Silver notebook's job.
# MAGIC
# MAGIC **Before running:** install the Event Hubs Spark connector on the
# MAGIC cluster (README, Step 3): Maven coordinate
# MAGIC `com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22`.

# COMMAND ----------

import json

dbutils.widgets.text("storage_account", "", "Storage account")
dbutils.widgets.text("eventhub_namespace", "", "Event Hubs namespace")
dbutils.widgets.text("event_hub_name", "orders", "Event hub name")
dbutils.widgets.dropdown("run_mode", "continuous", ["continuous", "once"], "Run mode")
dbutils.widgets.text("trigger_interval", "30 seconds", "Micro-batch interval")
dbutils.widgets.dropdown("starting_position", "earliest", ["earliest", "latest"], "Starting position (fresh checkpoint only)")

storage_account = dbutils.widgets.get("storage_account")
eventhub_namespace = dbutils.widgets.get("eventhub_namespace")
event_hub_name = dbutils.widgets.get("event_hub_name")
run_mode = dbutils.widgets.get("run_mode")
trigger_interval = dbutils.widgets.get("trigger_interval")
starting_position = dbutils.widgets.get("starting_position")

assert storage_account, "Set the storage_account widget to your ADLS Gen2 account name."
assert eventhub_namespace, "Set the eventhub_namespace widget to your Event Hubs namespace."
assert event_hub_name, "Set the event_hub_name widget, e.g. orders."
assert run_mode in ("continuous", "once"), "run_mode must be 'continuous' or 'once'."
assert starting_position in ("earliest", "latest"), "starting_position must be 'earliest' or 'latest'."

# The Event Hubs connection string lives in Key Vault; the Databricks
# secret scope "streaming-kv" is backed by that vault (see the README,
# Step 2). The storage key comes from the same scope.
account_key = dbutils.secrets.get(scope="streaming-kv", key="adls-account-key")
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", account_key
)
connection_string = dbutils.secrets.get(scope="streaming-kv", key="eventhubs-connection-string")

BRONZE = f"abfss://bronze@{storage_account}.dfs.core.windows.net"
CHECKPOINTS = f"abfss://checkpoints@{storage_account}.dfs.core.windows.net"
DB = "retail_streaming"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

print(f"event_hub={eventhub_namespace}/{event_hub_name}  run_mode={run_mode}  "
      f"trigger={trigger_interval}  starting_position={starting_position}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Event schema
# MAGIC
# MAGIC The producer sends one JSON object per order (see
# MAGIC `producer/produce_events.py`). Explicit schema — never let Spark
# MAGIC infer the schema of a stream, or one bad event changes the types
# MAGIC of the whole table.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType, TimestampType,
)
from pyspark.sql.functions import col, current_timestamp, from_json

event_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("total_amount", DoubleType(), True),
    # ISO 8601 UTC, e.g. 2026-12-02T23:41:05Z — the event time the
    # Silver and Gold notebooks use for watermarks.
    StructField("order_timestamp", TimestampType(), True),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the stream
# MAGIC
# MAGIC `startingPosition` is only honoured on a **fresh** checkpoint.
# MAGIC Once the checkpoint exists, a restart resumes from the last
# MAGIC committed offset — that is what makes the stream resumable.
# MAGIC
# MAGIC `maxEventsPerTrigger` caps each micro-batch at 1,000 events so
# MAGIC a backlog (e.g. after the cluster was stopped) drains in
# MAGIC controlled batches instead of one giant one.

# COMMAND ----------

if starting_position == "earliest":
    # offset -1 = from the start of the stream.
    start_json = json.dumps({"offset": "-1", "seqNo": -1, "enqueuedTime": None, "isInclusive": True})
else:
    # "@latest" = only events that arrive after the query starts.
    start_json = json.dumps({"offset": "@latest", "seqNo": -1, "enqueuedTime": None, "isInclusive": True})

eh_conf = {
    "eventhubs.connectionString": connection_string,
    "eventhubs.consumerGroup": "$Default",
    "eventhubs.startingPosition": start_json,
    "eventhubs.maxEventsPerTrigger": 1000,
}

raw_stream = (
    spark.readStream.format("eventhubs")
    .options(**eh_conf)
    .load()
)

# raw_stream columns: body (binary), offset, sequenceNumber,
# enqueuedTime, publisher, partitionKey. Parse the JSON body and
# keep the Event Hubs metadata as audit columns.
bronze_stream = (
    raw_stream
    .select(
        from_json(col("body").cast("string"), event_schema).alias("e"),
        col("partition").alias("_partition"),
        col("offset").alias("_offset"),
        col("enqueuedTime").alias("_event_enqueued_time"),
    )
    .select(
        "e.*",
        "_partition",
        "_offset",
        "_event_enqueued_time",
        current_timestamp().alias("_ingest_timestamp"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the stream to Bronze
# MAGIC
# MAGIC Append mode (every event is a new row — nothing is ever updated
# MAGIC in Bronze), Delta format, checkpoint in the `checkpoints`
# MAGIC container. The query name shows up in the Spark UI's Streaming
# MAGIC tab, which is where you watch it run.

# COMMAND ----------

writer = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINTS}/bronze_orders_stream")
    .option("path", f"{BRONZE}/bronze_orders_stream")
    .queryName("bronze_orders_stream")
)

if run_mode == "once":
    # availableNow: process everything currently in the hub, then stop.
    query = writer.trigger(availableNow=True).toTable(f"{DB}.bronze_orders_stream")
    query.awaitTermination()
    print("Once-run finished: all events currently in the hub are in Bronze.")
else:
    # Continuous: a micro-batch every trigger_interval, until stopped.
    query = writer.trigger(processingTime=trigger_interval).toTable(f"{DB}.bronze_orders_stream")
    print(
        f"Streaming query started (name=bronze_orders_stream, "
        f"trigger={trigger_interval}). Leave it running while the "
        f"producer sends events; stop it with query.stop() or from the "
        f"Streaming tab. Rows land in {DB}.bronze_orders_stream."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick check
# MAGIC
# MAGIC Run this cell in a *separate* notebook (or after stopping the
# MAGIC query) — a running streaming query locks the table for writes
# MAGIC from this notebook, but reads are fine.

# COMMAND ----------

# spark.sql(f"SELECT COUNT(*) AS rows FROM {DB}.bronze_orders_stream").show()
# spark.sql(f"SELECT * FROM {DB}.bronze_orders_stream ORDER BY _event_enqueued_time DESC LIMIT 5").show(truncate=False)
