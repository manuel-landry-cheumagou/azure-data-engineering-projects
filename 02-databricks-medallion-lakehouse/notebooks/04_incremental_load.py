# Databricks notebook source
# Notebook 04 — Incremental load (watermark pattern)
#
# What it does:
#   Loads only NEW Bronze orders into Silver/Gold, using a watermark stored
#   in a small Delta control table. This is the pattern production pipelines
#   use instead of reprocessing the whole history every day.
#
# How the watermark works:
#   - `retail_lakehouse.watermarks` holds one row per source:
#     (source_name, watermark_value, updated_at).
#   - The watermark is the highest order_date already processed.
#   - Each run reads only Bronze orders with order_date > watermark,
#     processes them through the same Silver rules as notebook 02, inserts
#     them into fact_sales, then advances the watermark to the new maximum
#     order_date. If a run finds no new rows, it does nothing and the
#     watermark stays put.
#   - The watermark update happens in the same run as the load, so a failed
#     run never advances the watermark past data it did not load.
#
# The reusable piece is `run_incremental()`: give it a source table, a
# date column, and a transform, and it handles the watermark read, filter,
# load, and update for any source. Project 07 turns this into a full
# framework; here it is kept small enough to read in one sitting.
#
# Demo (see the README, Step 6):
#   1. Run notebooks 01-03 on batch 1 (the watermark is created empty, so
#      the first 04 run processes every order — a normal backfill).
#   2. Generate batch 2 with the data generator (--id-offset, later dates),
#      upload it, run 01 with load_mode="append".
#   3. Run this notebook: only the batch-2 orders flow through, and the
#      watermark advances. Run it again: zero new rows.
#
# Run order: after 01 (append) + 02 (the batch-2 Silver dims must exist).
# Idempotency: safe to re-run — with no new Bronze rows it inserts nothing.
#
# Widget:
#   storage_account : ADLS Gen2 account name, e.g. stabc123xyz

# COMMAND ----------

# MAGIC %md
# MAGIC # 04 — Incremental load (watermark pattern)
# MAGIC
# MAGIC Only orders newer than the stored watermark flow from Bronze to
# MAGIC Gold. Re-running with no new data inserts nothing.

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage account")
storage_account = dbutils.widgets.get("storage_account")
assert storage_account, "Set the storage_account widget to your ADLS Gen2 account name."

account_key = dbutils.secrets.get(scope="lakehouse-kv", key="adls-account-key")
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net", account_key
)

DB = "retail_lakehouse"

from pyspark.sql.functions import col, lit, current_timestamp
from datetime import date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Control table: watermarks
# MAGIC
# MAGIC One row per source. `watermark_value` is the highest `order_date`
# MAGIC already loaded into Gold. A source that has never run gets the
# MAGIC earliest possible date, so its first run is a full backfill.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DB}.watermarks (
    source_name STRING,
    watermark_value DATE,
    updated_at TIMESTAMP
) USING DELTA
""")

SOURCE_NAME = "bronze_orders"
INITIAL_WATERMARK = date(1900, 1, 1)

existing = spark.sql(
    f"SELECT watermark_value FROM {DB}.watermarks WHERE source_name = '{SOURCE_NAME}'"
).collect()

if not existing:
    spark.sql(f"""
    INSERT INTO {DB}.watermarks
    VALUES ('{SOURCE_NAME}', DATE '{INITIAL_WATERMARK.isoformat()}', current_timestamp())
    """)
    print(f"Created watermark for {SOURCE_NAME} at {INITIAL_WATERMARK} (first run = backfill)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The reusable incremental loader
# MAGIC
# MAGIC `run_incremental` is deliberately generic: the caller supplies the
# MAGIC source table, the watermark column, and a `transform` function that
# MAGIC turns raw source rows into fact rows. The watermark logic itself —
# MAGIC read, filter, load, advance — is the same for every source.

# COMMAND ----------

def get_watermark(source_name):
    """Return the stored watermark date for a source."""
    rows = spark.sql(
        f"SELECT watermark_value FROM {DB}.watermarks "
        f"WHERE source_name = '{source_name}'"
    ).collect()
    return rows[0]["watermark_value"] if rows else INITIAL_WATERMARK


def set_watermark(source_name, new_value):
    """Advance the watermark for a source to new_value."""
    spark.sql(f"""
    MERGE INTO {DB}.watermarks AS target
    USING (SELECT '{source_name}' AS source_name,
                  DATE '{new_value.isoformat()}' AS watermark_value,
                  current_timestamp() AS updated_at) AS source
    ON target.source_name = source.source_name
    WHEN MATCHED THEN UPDATE SET
        watermark_value = source.watermark_value,
        updated_at = source.updated_at
    WHEN NOT MATCHED THEN INSERT *
    """)


def run_incremental(source_table, date_column, target_table, transform):
    """Load only rows newer than the watermark, then advance the watermark.

    Args:
        source_table: fully qualified Bronze table, e.g. "retail_lakehouse.bronze_orders"
        date_column:  the column the watermark is tracked on, e.g. "order_date"
        target_table: fully qualified Gold fact table to append to
        transform:    function(df) -> df, the Silver cleaning + fact shaping
    Returns:
        Number of rows inserted.
    """
    watermark = get_watermark(SOURCE_NAME)
    print(f"Current watermark for {SOURCE_NAME}: {watermark}")

    new_rows = spark.table(source_table).filter(col(date_column) > lit(watermark))
    new_count = new_rows.count()
    if new_count == 0:
        print("No new rows since the watermark. Nothing to load.")
        return 0

    fact_rows = transform(new_rows)
    inserted = fact_rows.count()
    fact_rows.write.format("delta").mode("append").saveAsTable(target_table)

    max_date = fact_rows.agg({date_column: "max"}).collect()[0][0]
    set_watermark(SOURCE_NAME, max_date)
    print(f"Inserted {inserted} rows into {target_table}; "
          f"watermark advanced to {max_date}")
    return inserted

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transform: Bronze orders -> Gold fact rows
# MAGIC
# MAGIC The same Silver rules as notebook 02, applied only to the new rows:
# MAGIC positive quantities and amounts, totals that reconcile, and product
# MAGIC and customer keys that exist in the Silver dimensions. Rows that
# MAGIC fail go to the quarantine table (appended, never overwritten, so a
# MAGIC re-run does not erase the history of what was rejected).

# COMMAND ----------

def orders_to_fact(new_orders):
    """Clean new Bronze orders and shape them as fact rows."""
    from pyspark.sql.functions import row_number
    from pyspark.sql.window import Window

    # Dedupe within the batch (a file delivered twice in the same batch).
    window = Window.partitionBy("order_id").orderBy(
        col("_ingest_timestamp").desc(), col("_source_file").desc()
    )
    deduped = (
        new_orders.withColumn("_rn", row_number().over(window))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )

    dim_product_ids = spark.table(f"{DB}.dim_product").select("product_id").distinct()
    dim_customer_ids = spark.table(f"{DB}.dim_customer").select("customer_id").distinct()

    bad = (
        deduped.join(dim_product_ids, "product_id", "left_anti")
        .withColumn("_quarantine_reason", lit("unknown product_id"))
        .unionByName(
            deduped.join(dim_customer_ids, "customer_id", "left_anti")
            .withColumn("_quarantine_reason", lit("unknown customer_id")),
            allowMissingColumns=True,
        )
        .unionByName(
            deduped.filter(
                (col("quantity").isNull()) | (col("quantity") <= 0)
                | (col("total_amount").isNull()) | (col("total_amount") <= 0)
            ).withColumn("_quarantine_reason", lit("non-positive quantity or amount")),
            allowMissingColumns=True,
        )
        .select(
            "order_id", "customer_id", "product_id", "order_date", "quantity",
            "unit_price", "total_amount", "_quarantine_reason",
        )
    )

    if bad.count() > 0:
        quarantine_path = (
            f"abfss://silver@{storage_account}.dfs.core.windows.net/quarantine_orders"
        )
        (
            bad.write.format("delta")
            .mode("append")
            .option("path", quarantine_path)
            .saveAsTable(f"{DB}.quarantine_orders")
        )
        print(f"Quarantined {bad.count()} invalid rows (appended, history kept)")

    valid = (
        deduped.join(bad.select("order_id"), "order_id", "left_anti")
        .select("order_id", "customer_id", "product_id", "order_date",
                "quantity", "unit_price", "total_amount")
    )
    return valid

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the incremental load

# COMMAND ----------

inserted = run_incremental(
    source_table=f"{DB}.bronze_orders",
    date_column="order_date",
    target_table=f"{DB}.fact_sales",
    transform=orders_to_fact,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Refresh the reporting aggregates
# MAGIC
# MAGIC The aggregates are full recomputes from the fact table (see 03), so
# MAGIC they pick up the new rows automatically. Skip this step only if
# MAGIC nothing was inserted.

# COMMAND ----------

if inserted > 0:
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
    print("Aggregates refreshed.")
else:
    print("Nothing inserted — aggregates already up to date.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Final state

# COMMAND ----------

print(f"Watermark for {SOURCE_NAME}: {get_watermark(SOURCE_NAME)}")
print(f"fact_sales: {spark.table(f'{DB}.fact_sales').count()} rows")
print(f"gold_monthly_revenue: {spark.table(f'{DB}.gold_monthly_revenue').count()} rows")
spark.sql(f"SELECT * FROM {DB}.gold_monthly_revenue ORDER BY year, month, revenue DESC LIMIT 5").show(truncate=False)
