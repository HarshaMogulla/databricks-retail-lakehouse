# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Streaming: Bronze → Silver Orders (Incremental Batch)
# MAGIC
# MAGIC Uses **Delta Change Data Feed** + a **watermark table** to process only new rows
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import (
    col, trim, to_date, to_timestamp, when, lit, current_timestamp
)
from pyspark.sql.types import DoubleType

T_WATERMARKS = "retail_silver.stream_watermarks"

VALID_STATUSES = ["completed", "shipped", "processing", "cancelled", "returned", "pending"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Watermark Table

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {T_WATERMARKS} (
        stream_name   STRING,
        last_version  LONG,
        updated_at    TIMESTAMP
    ) USING DELTA
""")
print(f"Watermark table ready: {T_WATERMARKS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Watermark Helpers

# COMMAND ----------

def get_watermark(stream_name):
    rows = spark.table(T_WATERMARKS).filter(f"stream_name = '{stream_name}'").collect()
    return rows[0]["last_version"] if rows else None

def set_watermark(stream_name, version):
    spark.sql(f"""
        MERGE INTO {T_WATERMARKS} tgt
        USING (SELECT '{stream_name}' AS stream_name, {version} AS last_version, current_timestamp() AS updated_at) src
        ON tgt.stream_name = src.stream_name
        WHEN MATCHED THEN UPDATE SET last_version = src.last_version, updated_at = src.updated_at
        WHEN NOT MATCHED THEN INSERT *
    """)

def get_current_version(table_name):
    return spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").select("version").first()["version"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Orders → Silver

# COMMAND ----------

current_v = get_current_version(T_BRONZE_ORDERS)
last_v    = get_watermark("bronze_orders")

print(f"Bronze orders — current version: {current_v}, last processed: {last_v}")

if last_v is None:
    # First run — process everything using current snapshot
    df_new = spark.table(T_BRONZE_ORDERS)
    print(f"First run: reading full table ({df_new.count():,} rows)")
elif last_v >= current_v:
    df_new = None
    print("No new data since last run.")
else:
    df_new = (spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", last_v + 1)
        .table(T_BRONZE_ORDERS)
        .filter(col("_change_type").isin(["insert", "update_postimage"]))
        .drop("_change_type", "_commit_version", "_commit_timestamp"))
    print(f"Incremental: reading versions {last_v+1} → {current_v} ({df_new.count():,} rows)")

# COMMAND ----------

if df_new and df_new.count() > 0:
    df_cast = (df_new
        .withColumn("total_amount",   col("total_amount").cast(DoubleType()))
        .withColumn("status",         trim(col("status")))
        .withColumn("payment_method", trim(col("payment_method")))
        .withColumn("order_date",     to_timestamp(col("order_date")))
        .withColumn("order_date_dt",  to_date(col("order_date")))
        .withColumn("created_at",     to_timestamp(col("created_at")))
        .withColumn("_silver_processed_at", current_timestamp()))

    df_good = df_cast.filter(
        col("status").isin(VALID_STATUSES) &
        col("total_amount").isNotNull() &
        (col("total_amount") >= 0) &
        col("order_date_dt").isNotNull())

    df_bad = df_cast.filter(
        ~col("status").isin(VALID_STATUSES) |
        col("total_amount").isNull() |
        (col("total_amount") < 0) |
        col("order_date_dt").isNull()
    ).withColumn("_quarantine_reason", lit("incremental: invalid status/amount/date"))

    silver_cols = ["order_id","customer_id","store_id","order_date","order_date_dt",
                   "status","total_amount","payment_method","shipping_address","created_at",
                   "_ingested_at","_batch_id","_silver_processed_at"]

    good_count = df_good.count()
    bad_count  = df_bad.count()

    if good_count > 0:
        df_good.select(*silver_cols).write.format("delta").mode("append").saveAsTable(T_SILVER_ORDERS)
    if bad_count > 0:
        df_bad.write.format("delta").mode("append").saveAsTable(T_SILVER_ORDERS_QUARANTINE)

    set_watermark("bronze_orders", current_v)
    print(f"Done — +{good_count} silver orders | +{bad_count} quarantined | watermark → v{current_v}")
else:
    print("Nothing to process.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Order Items → Silver

# COMMAND ----------

from pyspark.sql.types import IntegerType

current_v_oi = get_current_version(T_BRONZE_ORDER_ITEMS)
last_v_oi    = get_watermark("bronze_order_items")

print(f"Bronze order_items — current version: {current_v_oi}, last processed: {last_v_oi}")

if last_v_oi is None:
    df_new_oi = spark.table(T_BRONZE_ORDER_ITEMS)
    print(f"First run: reading full table ({df_new_oi.count():,} rows)")
elif last_v_oi >= current_v_oi:
    df_new_oi = None
    print("No new data since last run.")
else:
    df_new_oi = (spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", last_v_oi + 1)
        .table(T_BRONZE_ORDER_ITEMS)
        .filter(col("_change_type").isin(["insert", "update_postimage"]))
        .drop("_change_type", "_commit_version", "_commit_timestamp"))
    print(f"Incremental: {df_new_oi.count():,} new rows")

# COMMAND ----------

if df_new_oi and df_new_oi.count() > 0:
    df_cast_oi = (df_new_oi
        .withColumn("quantity",   col("quantity").cast(IntegerType()))
        .withColumn("unit_price", col("unit_price").cast(DoubleType()))
        .withColumn("discount",   col("discount").cast(DoubleType()))
        .withColumn("line_total", col("line_total").cast(DoubleType()))
        .filter(col("quantity") > 0)
        .filter(col("unit_price") > 0)
        .withColumn("_silver_processed_at", current_timestamp()))

    silver_oi_cols = ["order_item_id","order_id","product_id","quantity",
                      "unit_price","discount","line_total",
                      "_ingested_at","_batch_id","_silver_processed_at"]

    count_oi = df_cast_oi.count()
    df_cast_oi.select(*silver_oi_cols).write.format("delta").mode("append").saveAsTable(T_SILVER_ORDER_ITEMS)
    set_watermark("bronze_order_items", current_v_oi)
    print(f"Done — +{count_oi} silver order items | watermark → v{current_v_oi}")
else:
    print("Nothing to process.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

print("Silver orders total:      ", spark.table(T_SILVER_ORDERS).count())
print("Silver order_items total: ", spark.table(T_SILVER_ORDER_ITEMS).count())
print("Quarantined orders:       ", spark.table(T_SILVER_ORDERS_QUARANTINE).count())
display(spark.table(T_WATERMARKS))
