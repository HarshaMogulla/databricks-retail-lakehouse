# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver - Order Items

# COMMAND ----------

from pyspark.sql.functions import col, row_number, current_timestamp, abs as fabs, round as fround
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window

df_bronze    = spark.table(T_BRONZE_ORDER_ITEMS)
window_dedup = Window.partitionBy("order_item_id").orderBy(col("_ingested_at").desc())
df_deduped   = (df_bronze
    .withColumn("_rn", row_number().over(window_dedup))
    .filter(col("_rn")==1).drop("_rn")
    .filter(col("order_item_id").isNotNull()))

df_silver = (df_deduped.select(
    col("order_item_id"), col("order_id"), col("product_id"),
    col("quantity").cast(IntegerType()).alias("quantity"),
    col("unit_price").cast(DoubleType()).alias("unit_price"),
    col("discount").cast(DoubleType()).alias("discount"),
    col("line_total").cast(DoubleType()).alias("line_total"),
    col("_ingested_at"), col("_batch_id"),
    current_timestamp().alias("_silver_processed_at"),
).filter(col("quantity") > 0).filter(col("unit_price") > 0))

mismatch = df_silver.withColumn("expected",
    fround(col("unit_price")*col("quantity")*(1-col("discount")), 2)
).filter(fabs(col("line_total")-col("expected")) > 0.01).count()
print(f"Line total mismatches: {mismatch:,}")

df_silver.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_ORDER_ITEMS)
print(f"Silver order items: {df_silver.count():,}")
display(spark.table(T_SILVER_ORDER_ITEMS).limit(5))
