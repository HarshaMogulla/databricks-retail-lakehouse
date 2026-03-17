# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze - Orders

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit, to_date
import uuid

BATCH_ID   = str(uuid.uuid4())[:8]
schema_cols = ["order_id","customer_id","store_id","order_date","status",
               "total_amount","payment_method","shipping_address","created_at"]

df_src    = spark.table(T_SRC_ORDERS).select(*schema_cols)
df_bronze = (df_src
    .withColumn("_ingested_at",    current_timestamp())
    .withColumn("_source_table",   lit(T_SRC_ORDERS))
    .withColumn("_batch_id",       lit(BATCH_ID))
    .withColumn("_ingestion_date", to_date(current_timestamp())))

df_bronze.write.format("delta").mode("overwrite").saveAsTable(T_BRONZE_ORDERS)
print(f"Bronze orders: {df_bronze.count():,}  |  Batch: {BATCH_ID}")
display(spark.table(T_BRONZE_ORDERS).groupBy("status").count().orderBy("count", ascending=False))
