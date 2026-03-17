# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Streaming: Real-Time Sales Dashboard (Incremental)
# MAGIC
# MAGIC Reads **only new Silver orders** since last run using Delta CDF + watermark tracking.
# MAGIC MERGE upserts into `retail_gold.realtime_dashboard` so totals always accumulate correctly.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, sum as fsum, avg, countDistinct,
    round as fround, current_timestamp, max as fmax
)
from delta.tables import DeltaTable

T_WATERMARKS = "retail_silver.stream_watermarks"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Dashboard Table (if not exists)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {T_GOLD_REALTIME} (
        store_id         STRING,
        order_date       STRING,
        payment_method   STRING,
        total_orders     LONG,
        total_revenue    DOUBLE,
        avg_order_value  DOUBLE,
        unique_customers LONG,
        last_updated     TIMESTAMP
    ) USING DELTA
""")
print(f"Dashboard table ready: {T_GOLD_REALTIME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Only New Silver Orders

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

current_v = get_current_version(T_SILVER_ORDERS)
last_v    = get_watermark("silver_orders_dashboard")

# Find the earliest version that has CDF enabled (change data recorded)
_cdf_min_v = None
try:
    _hist = spark.sql(f"DESCRIBE HISTORY {T_SILVER_ORDERS}").orderBy("version").collect()
    for row in _hist:
        props = row["operationParameters"] or {}
        # CDF data is only available from the version AFTER CDF was enabled
        if "delta.enableChangeDataFeed" in str(props):
            _cdf_min_v = row["version"]
            break
    # Also check table properties — CDF might have been enabled via ALTER TABLE
    _tbl_props = spark.sql(f"SHOW TBLPROPERTIES {T_SILVER_ORDERS}").filter("key = 'delta.enableChangeDataFeed'").collect()
    if _tbl_props and _tbl_props[0]["value"] == "true" and _cdf_min_v is None:
        _cdf_min_v = current_v  # CDF just enabled, only future versions will have data
except Exception:
    _cdf_min_v = None

print(f"Silver orders — current version: {current_v}, last dashboard update: {last_v}, CDF available from: {_cdf_min_v}")

if last_v is None or (_cdf_min_v is not None and last_v < _cdf_min_v):
    # First run or watermark points to a version before CDF was enabled — do a full read
    df_new = spark.table(T_SILVER_ORDERS).filter(col("status").isin(["completed","shipped"]))
    print(f"Full table read ({df_new.count():,} rows) — CDF not available for older versions")
elif last_v >= current_v:
    df_new = None
    print("Dashboard already up to date.")
else:
    df_new = (spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", last_v + 1)
        .table(T_SILVER_ORDERS)
        .filter(col("_change_type").isin(["insert", "update_postimage"]))
        .filter(col("status").isin(["completed","shipped"]))
        .drop("_change_type","_commit_version","_commit_timestamp"))
    print(f"Incremental: {df_new.count():,} new orders to aggregate")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregate + MERGE into Dashboard

# COMMAND ----------

if df_new and df_new.count() > 0:
    df_agg = (df_new
        .withColumn("order_date_str", col("order_date_dt").cast("string"))
        .groupBy("store_id", "order_date_str", "payment_method")
        .agg(
            count("order_id").alias("batch_orders"),
            fsum("total_amount").alias("batch_revenue"),
            avg("total_amount").alias("batch_avg_order"),
            countDistinct("customer_id").alias("batch_customers"),
        ))

    dashboard = DeltaTable.forName(spark, T_GOLD_REALTIME)
    (dashboard.alias("tgt")
        .merge(
            df_agg.alias("src"),
            "tgt.store_id = src.store_id AND tgt.order_date = src.order_date_str AND tgt.payment_method = src.payment_method"
        )
        .whenMatchedUpdate(set={
            "total_orders"     : "tgt.total_orders + src.batch_orders",
            "total_revenue"    : "ROUND(tgt.total_revenue + src.batch_revenue, 2)",
            "avg_order_value"  : "ROUND((tgt.total_revenue + src.batch_revenue) / (tgt.total_orders + src.batch_orders), 2)",
            "unique_customers" : "tgt.unique_customers + src.batch_customers",
            "last_updated"     : "current_timestamp()",
        })
        .whenNotMatchedInsert(values={
            "store_id"         : "src.store_id",
            "order_date"       : "src.order_date_str",
            "payment_method"   : "src.payment_method",
            "total_orders"     : "src.batch_orders",
            "total_revenue"    : "ROUND(src.batch_revenue, 2)",
            "avg_order_value"  : "ROUND(src.batch_avg_order, 2)",
            "unique_customers" : "src.batch_customers",
            "last_updated"     : "current_timestamp()",
        })
        .execute())

    set_watermark("silver_orders_dashboard", current_v)
    print(f"Dashboard updated — {df_agg.count()} store/date/payment combos merged | watermark → v{current_v}")
else:
    print("Nothing to update.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Live Dashboard Preview

# COMMAND ----------

print(f"Dashboard rows: {spark.table(T_GOLD_REALTIME).count():,}")
display(spark.table(T_GOLD_REALTIME)
    .orderBy(col("last_updated").desc(), col("total_revenue").desc())
    .limit(20))

# COMMAND ----------

display(spark.table(T_GOLD_REALTIME)
    .groupBy("store_id")
    .agg(
        fsum("total_orders").alias("total_orders"),
        fround(fsum("total_revenue"),2).alias("total_revenue"),
        fmax("last_updated").alias("last_refreshed")
    )
    .orderBy("total_revenue", ascending=False))
