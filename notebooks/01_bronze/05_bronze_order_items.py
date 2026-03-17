# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze - Order Items

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit
import uuid

BATCH_ID   = str(uuid.uuid4())[:8]
schema_cols = ["order_item_id","order_id","product_id","quantity","unit_price","discount","line_total"]

df_src    = spark.table(T_SRC_ORDER_ITEMS).select(*schema_cols)
df_bronze = (df_src
    .withColumn("_ingested_at",  current_timestamp())
    .withColumn("_source_table", lit(T_SRC_ORDER_ITEMS))
    .withColumn("_batch_id",     lit(BATCH_ID)))

df_bronze.write.format("delta").mode("overwrite").saveAsTable(T_BRONZE_ORDER_ITEMS)
print(f"Bronze order items: {df_bronze.count():,}  |  Batch: {BATCH_ID}")
display(spark.table(T_BRONZE_ORDER_ITEMS).limit(5))
