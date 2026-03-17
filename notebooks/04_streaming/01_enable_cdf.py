# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Enable Change Data Feed (CDF)
# MAGIC
# MAGIC Enables Delta Change Data Feed on Bronze tables so the streaming pipeline
# MAGIC can efficiently read only new/changed rows using `readChangeFeed`.
# MAGIC

# COMMAND ----------

cdf_tables = [
    T_BRONZE_ORDERS,
    T_BRONZE_ORDER_ITEMS,
    T_BRONZE_CUSTOMERS,
    T_BRONZE_INVENTORY,
    # Silver tables needed by 04_stream_realtime_agg
    T_SILVER_ORDERS,
]

for t in cdf_tables:
    spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    print(f"CDF enabled → {t}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify CDF is active

# COMMAND ----------

for t in cdf_tables:
    props = spark.sql(f"SHOW TBLPROPERTIES {t}").filter("key = 'delta.enableChangeDataFeed'")
    val = props.collect()
    status = val[0]["value"] if val else "NOT SET"
    print(f"{t:<45} CDF = {status}")
