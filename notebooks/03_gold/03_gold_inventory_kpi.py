# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold - Inventory KPI
# MAGIC
# MAGIC Days-of-supply, stockout risk tiers, overstock detection.

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum as fsum, count, round as fround, when, lit, datediff, current_date
)

LOOKBACK_DAYS = 90

df_inventory = spark.table(T_SILVER_INVENTORY)
df_orders    = spark.table(T_SILVER_ORDERS).filter(col("status").isin(["completed","shipped"]))
df_oi        = spark.table(T_SILVER_ORDER_ITEMS)
df_products  = spark.table(T_SILVER_PRODUCTS).select("product_id","product_name","category","subcategory","brand","price","cost")
df_stores    = spark.table(T_SILVER_STORES).select("store_id","store_name","city","state")

df_velocity = (df_oi
    .join(df_orders.select("order_id","store_id","order_date_dt"), "order_id","inner")
    .filter(datediff(current_date(), col("order_date_dt")) <= LOOKBACK_DAYS)
    .groupBy("product_id","store_id")
    .agg(fsum("quantity").alias(f"units_{LOOKBACK_DAYS}d"))
    .withColumn("daily_velocity",   fround(col(f"units_{LOOKBACK_DAYS}d")/LOOKBACK_DAYS,3))
    .withColumn("monthly_velocity", fround(col("daily_velocity")*30,1)))

df_kpi = (df_inventory
    .join(df_velocity, ["product_id","store_id"],"left")
    .join(df_products, "product_id","left")
    .join(df_stores,   "store_id",  "left")
    .withColumn("days_of_supply",
        fround(when(col("daily_velocity")>0, col("qty_on_hand")/col("daily_velocity")).otherwise(lit(999)),1))
    .withColumn("inventory_value", fround(col("qty_on_hand")*col("cost"),2))
    .withColumn("stockout_risk",
        when(col("days_of_supply")<=7,  lit("Critical"))
        .when(col("days_of_supply")<=14, lit("High"))
        .when(col("days_of_supply")<=30, lit("Medium"))
        .otherwise(lit("Low")))
    .withColumn("overstock_flag",
        when((col("monthly_velocity")>0)&(col("qty_on_hand")>col("monthly_velocity")*3), lit(True)).otherwise(lit(False)))
    .withColumn("reorder_recommendation",
        when(col("below_reorder")==True, lit("Reorder Now"))
        .when(col("stockout_risk").isin(["Critical","High"]), lit("Reorder Soon"))
        .otherwise(lit("OK"))))

df_kpi.write.format("delta").mode("overwrite").saveAsTable(T_GOLD_INVENTORY_KPI)
print(f"Inventory KPI rows: {df_kpi.count():,}")

# COMMAND ----------

display(spark.table(T_GOLD_INVENTORY_KPI)
    .groupBy("stockout_risk")
    .agg(count("*").alias("combos"), fround(fsum("inventory_value"),2).alias("total_inv_value"))
    .orderBy("combos", ascending=False))
