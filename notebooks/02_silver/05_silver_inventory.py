# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver - Inventory

# COMMAND ----------

from pyspark.sql.functions import col, to_date, to_timestamp, row_number, current_timestamp, when, lit
from pyspark.sql.types import IntegerType, BooleanType
from pyspark.sql.window import Window

df_bronze    = spark.table(T_BRONZE_INVENTORY)
window_dedup = Window.partitionBy("product_id","store_id","snapshot_date") \
                     .orderBy(col("_ingested_at").desc())
df_deduped   = (df_bronze
    .withColumn("_rn", row_number().over(window_dedup))
    .filter(col("_rn")==1).drop("_rn"))

df_silver = (df_deduped.select(
    col("inventory_id"), col("product_id"), col("store_id"),
    col("qty_on_hand").cast(IntegerType()).alias("qty_on_hand"),
    col("reorder_level").cast(IntegerType()).alias("reorder_level"),
    when(col("below_reorder")=="True",  lit(True))
        .when(col("below_reorder")=="False", lit(False))
        .otherwise(lit(None)).cast(BooleanType()).alias("below_reorder"),
    to_date(col("snapshot_date"), "yyyy-MM-dd").alias("snapshot_date"),
    to_timestamp(col("last_updated")).alias("last_updated"),
    col("_ingested_at"), col("_batch_id"),
    current_timestamp().alias("_silver_processed_at"),
).filter(col("qty_on_hand") >= 0))

mismatch = df_silver.filter(col("below_reorder") != (col("qty_on_hand") < col("reorder_level"))).count()
print(f"below_reorder flag mismatches: {mismatch:,}")

df_silver.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_INVENTORY)
print(f"Silver inventory: {df_silver.count():,}  |  Below reorder: {df_silver.filter(col('below_reorder')==True).count():,}")
display(spark.table(T_SILVER_INVENTORY).limit(5))
