# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver - Customers
# MAGIC
# MAGIC | Step | Detail |
# MAGIC |------|--------|
# MAGIC | Dedup | Keep latest per `customer_id` by `_ingested_at` |
# MAGIC | Cast | Parse dates, cast boolean |
# MAGIC | Standardize | Lowercase email, trim names |
# MAGIC | Null drop | Remove null `customer_id` |
# MAGIC | DQ | Assert 0 duplicates, valid emails, valid segments |

# COMMAND ----------

from pyspark.sql.functions import (
    col, trim, lower, upper, to_timestamp, to_date,
    when, lit, row_number, current_timestamp
)
from pyspark.sql.window import Window
from pyspark.sql.functions import count as fcount

# COMMAND ----------

df_bronze = spark.table(T_BRONZE_CUSTOMERS)
print(f"Bronze rows: {df_bronze.count():,}")

# Dedup: keep latest per customer_id
window_dedup = Window.partitionBy("customer_id").orderBy(col("_ingested_at").desc())
df_deduped = (df_bronze
    .withColumn("_rn", row_number().over(window_dedup))
    .filter(col("_rn") == 1).drop("_rn")
    .filter(col("customer_id").isNotNull()))
print(f"After dedup: {df_deduped.count():,}  (removed {df_bronze.count() - df_deduped.count():,} dupes)")

# COMMAND ----------

df_silver = (df_deduped.select(
    col("customer_id"),
    trim(col("first_name")).alias("first_name"),
    trim(col("last_name")).alias("last_name"),
    lower(trim(col("email"))).alias("email"),
    trim(col("phone")).alias("phone"),
    trim(col("address")).alias("address"),
    trim(col("city")).alias("city"),
    upper(trim(col("state"))).alias("state"),
    trim(col("zip_code")).alias("zip_code"),
    trim(col("country")).alias("country"),
    when(col("gender").isin("M","F","Other"), col("gender")).otherwise(lit("Unknown")).alias("gender"),
    to_date(col("date_of_birth"), "yyyy-MM-dd").alias("date_of_birth"),
    col("segment"),
    to_timestamp(col("created_at")).alias("created_at"),
    when(lower(col("is_active"))=="true", lit(True))
        .when(lower(col("is_active"))=="false", lit(False))
        .otherwise(lit(None)).cast("boolean").alias("is_active"),
    col("_ingested_at"),
    col("_batch_id"),
    current_timestamp().alias("_silver_processed_at"),
))

# COMMAND ----------
# MAGIC %md
# MAGIC ## DQ Checks

# COMMAND ----------

assert df_silver.groupBy("customer_id").agg(fcount("*").alias("c")).filter(col("c")>1).count()==0, "DQ FAIL: duplicate customer_ids"
assert df_silver.filter(~col("email").contains("@")).count()==0, "DQ FAIL: invalid emails"
assert df_silver.filter(~col("segment").isin(["Bronze","Silver","Gold","Platinum"])).count()==0, "DQ FAIL: invalid segment"
print("All DQ checks passed.")

# COMMAND ----------

df_silver.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_CUSTOMERS)
print(f"Silver customers: {df_silver.count():,}")
display(spark.table(T_SILVER_CUSTOMERS).groupBy("segment").count().orderBy("count", ascending=False))
