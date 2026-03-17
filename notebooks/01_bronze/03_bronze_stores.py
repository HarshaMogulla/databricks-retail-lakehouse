# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze - Stores

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit
import uuid

BATCH_ID   = str(uuid.uuid4())[:8]
schema_cols = ["store_id","store_name","city","state","country","store_type","opened_date","sqft","manager"]

df_src    = spark.table(T_SRC_STORES).select(*schema_cols)
df_bronze = (df_src
    .withColumn("_ingested_at",  current_timestamp())
    .withColumn("_source_table", lit(T_SRC_STORES))
    .withColumn("_batch_id",     lit(BATCH_ID)))

df_bronze.write.format("delta").mode("overwrite").saveAsTable(T_BRONZE_STORES)
print(f"Bronze stores: {df_bronze.count():,}  |  Batch: {BATCH_ID}")
display(spark.table(T_BRONZE_STORES))
