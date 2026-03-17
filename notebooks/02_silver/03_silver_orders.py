# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver - Orders
# MAGIC Bad records (invalid status / negative amount) → quarantine table.

# COMMAND ----------

from pyspark.sql.functions import (
    col, to_timestamp, to_date, lit, row_number, current_timestamp, when, trim, lower
)
from pyspark.sql.types import DoubleType
from pyspark.sql.window import Window

VALID_STATUSES = ["completed", "shipped", "processing", "cancelled", "returned"]

df_bronze    = spark.table(T_BRONZE_ORDERS)
window_dedup = Window.partitionBy("order_id").orderBy(col("_ingested_at").desc())
df_deduped   = (df_bronze
    .withColumn("_rn", row_number().over(window_dedup))
    .filter(col("_rn")==1).drop("_rn")
    .filter(col("order_id").isNotNull()))

df_cast = (df_deduped.select(
    col("order_id"), col("customer_id"), col("store_id"),
    to_timestamp(col("order_date")).alias("order_date"),
    to_date(col("order_date")).alias("order_date_dt"),
    lower(trim(col("status"))).alias("status"),
    col("total_amount").cast(DoubleType()).alias("total_amount"),
    trim(col("payment_method")).alias("payment_method"),
    col("shipping_address"),
    to_timestamp(col("created_at")).alias("created_at"),
    col("_ingested_at"), col("_batch_id"),
))

df_good = (df_cast
    .filter(col("status").isin(VALID_STATUSES))
    .filter(col("total_amount") > 0)
    .filter(col("customer_id").isNotNull())
    .withColumn("_silver_processed_at", current_timestamp()))

df_quarantine = (df_cast
    .filter(~col("status").isin(VALID_STATUSES) |
            (col("total_amount") <= 0) |
            col("customer_id").isNull())
    .withColumn("_quarantine_reason",
        when(~col("status").isin(VALID_STATUSES), lit("invalid_status"))
        .when(col("total_amount") <= 0, lit("non_positive_amount"))
        .otherwise(lit("null_customer_id")))
    .withColumn("_quarantined_at", current_timestamp()))

print(f"Good: {df_good.count():,}  |  Quarantine: {df_quarantine.count():,}")

df_good.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_ORDERS)
df_quarantine.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_ORDERS_QUARANTINE)
print("Written silver.orders and silver.orders_quarantine")
display(spark.table(T_SILVER_ORDERS).groupBy("status").count().orderBy("count", ascending=False))
