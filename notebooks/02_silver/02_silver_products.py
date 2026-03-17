# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Silver - Products

# COMMAND ----------

from pyspark.sql.functions import (
    col, trim, to_timestamp, when, lit, row_number, current_timestamp, round as fround
)
from pyspark.sql.types import DoubleType, BooleanType
from pyspark.sql.window import Window

df_bronze    = spark.table(T_BRONZE_PRODUCTS)
window_dedup = Window.partitionBy("product_id").orderBy(col("_ingested_at").desc())
df_deduped   = (df_bronze
    .withColumn("_rn", row_number().over(window_dedup))
    .filter(col("_rn")==1).drop("_rn")
    .filter(col("product_id").isNotNull()))

df_silver = (df_deduped.select(
    col("product_id"),
    trim(col("product_name")).alias("product_name"),
    trim(col("category")).alias("category"),
    trim(col("subcategory")).alias("subcategory"),
    trim(col("brand")).alias("brand"),
    trim(col("sku")).alias("sku"),
    col("cost").cast(DoubleType()).alias("cost"),
    col("price").cast(DoubleType()).alias("price"),
    col("weight_kg").cast(DoubleType()).alias("weight_kg"),
    col("supplier_id"),
    when(col("is_active")=="True", lit(True))
        .when(col("is_active")=="False", lit(False))
        .otherwise(lit(None)).cast(BooleanType()).alias("is_active"),
    to_timestamp(col("created_at")).alias("created_at"),
    fround((col("price").cast(DoubleType())-col("cost").cast(DoubleType()))
           /col("price").cast(DoubleType())*100, 2).alias("margin_pct"),
    col("_ingested_at"), col("_batch_id"),
    current_timestamp().alias("_silver_processed_at"),
))

assert df_silver.filter(col("price") < col("cost")).count()==0, "DQ FAIL: price < cost"
assert df_silver.filter(col("price") <= 0).count()==0, "DQ FAIL: price <= 0"
print("DQ checks passed.")

df_silver.write.format("delta").mode("overwrite").saveAsTable(T_SILVER_PRODUCTS)
print(f"Silver products: {df_silver.count():,}")
display(spark.table(T_SILVER_PRODUCTS).groupBy("category").count().orderBy("count", ascending=False))
