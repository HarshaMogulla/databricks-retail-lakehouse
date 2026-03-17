# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze - Inventory

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit
import uuid

BATCH_ID   = str(uuid.uuid4())[:8]
schema_cols = ["inventory_id","product_id","store_id","qty_on_hand","reorder_level",
               "below_reorder","snapshot_date","last_updated"]

df_src    = spark.table(T_SRC_INVENTORY).select(*schema_cols)
df_bronze = (df_src
    .withColumn("_ingested_at",  current_timestamp())
    .withColumn("_source_table", lit(T_SRC_INVENTORY))
    .withColumn("_batch_id",     lit(BATCH_ID)))

df_bronze.write.format("delta").mode("overwrite").saveAsTable(T_BRONZE_INVENTORY)
print(f"Bronze inventory: {df_bronze.count():,}  |  Batch: {BATCH_ID}")
display(spark.table(T_BRONZE_INVENTORY).limit(5))
