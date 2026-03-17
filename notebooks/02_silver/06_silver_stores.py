# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver - Stores
# MAGIC
# MAGIC Dedup, trim, type casting, DQ assertions → writes Silver Delta.

# COMMAND ----------

from pyspark.sql.functions import (
    col, trim, to_timestamp, row_number, current_timestamp
)
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window

df_bronze    = spark.table(T_BRONZE_STORES)
window_dedup = Window.partitionBy("store_id").orderBy(col("_ingested_at").desc())
df_deduped   = (df_bronze
    .withColumn("_rn", row_number().over(window_dedup))
    .filter(col("_rn")==1).drop("_rn")
    .filter(col("store_id").isNotNull()))

df_silver = (df_deduped.select(
    col("store_id"),
    trim(col("store_name")).alias("store_name"),
    trim(col("store_type")).alias("store_type"),
    trim(col("city")).alias("city"),
    trim(col("state")).alias("state"),
    trim(col("country")).alias("country"),
    col("sqft").cast(IntegerType()).alias("sqft"),
    trim(col("manager")).alias("manager"),
    to_timestamp(col("opened_date")).alias("opened_date"),
    col("_ingested_at"), col("_batch_id"),
    current_timestamp().alias("_silver_processed_at"),
))

# COMMAND ----------

assert df_silver.filter(col("store_id").isNull()).count()==0, "DQ FAIL: null store_id"
assert df_silver.groupBy("store_id").count().filter(col("count")>1).count()==0, "DQ FAIL: duplicate store_id"
print("DQ checks passed.")

df_silver.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_STORES)
print(f"Silver stores: {df_silver.count():,}")

# COMMAND ----------

display(spark.table(T_SILVER_STORES))
