# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze - Products

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit
import uuid

BATCH_ID   = str(uuid.uuid4())[:8]
schema_cols = ["product_id","product_name","category","subcategory","brand","sku",
               "cost","price","weight_kg","supplier_id","is_active","created_at"]

df_src    = spark.table(T_SRC_PRODUCTS).select(*schema_cols)
df_bronze = (df_src
    .withColumn("_ingested_at",  current_timestamp())
    .withColumn("_source_table", lit(T_SRC_PRODUCTS))
    .withColumn("_batch_id",     lit(BATCH_ID)))

df_bronze.write.format("delta").mode("overwrite").saveAsTable(T_BRONZE_PRODUCTS)
print(f"Bronze products: {df_bronze.count():,}  |  Batch: {BATCH_ID}")
display(spark.table(T_BRONZE_PRODUCTS).limit(5))
