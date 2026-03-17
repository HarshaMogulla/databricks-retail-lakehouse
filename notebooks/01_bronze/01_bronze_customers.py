# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Bronze - Customers
# MAGIC
# MAGIC Reads from source landing table → enforces schema → adds audit columns → writes Bronze Delta.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import current_timestamp, lit
import uuid

BATCH_ID = str(uuid.uuid4())[:8]

# Explicit schema — all StringType in Bronze (raw as-is from source)
schema_cols = [
    "customer_id", "first_name", "last_name", "email", "phone",
    "address", "city", "state", "zip_code", "country",
    "gender", "date_of_birth", "segment", "created_at", "is_active",
]

# COMMAND ----------

df_src = spark.table(T_SRC_CUSTOMERS).select(*schema_cols)
print(f"Source rows: {df_src.count():,}")

df_bronze = (df_src
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_table", lit(T_SRC_CUSTOMERS))
    .withColumn("_batch_id",     lit(BATCH_ID)))

df_bronze.write.format("delta").mode("overwrite").saveAsTable(T_BRONZE_CUSTOMERS)
print(f"Written → {T_BRONZE_CUSTOMERS}  |  Batch: {BATCH_ID}")

# COMMAND ----------

df_check = spark.table(T_BRONZE_CUSTOMERS)
print(f"Bronze customers: {df_check.count():,}")
display(df_check.limit(5))
