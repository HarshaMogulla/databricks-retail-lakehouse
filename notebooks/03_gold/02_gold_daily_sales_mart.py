# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold - Daily Sales Mart
# MAGIC
# MAGIC Day × Store × Category grain with rolling 7d/30d windows and day-over-day % change.

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, sum as fsum, avg, countDistinct, round as fround,
    date_format, lag, when
)
from pyspark.sql.window import Window

df_orders   = spark.table(T_SILVER_ORDERS).filter(col("status").isin(["completed","shipped"]))
df_oi       = spark.table(T_SILVER_ORDER_ITEMS)
df_products = spark.table(T_SILVER_PRODUCTS).select("product_id","category","subcategory")
df_stores   = spark.table(T_SILVER_STORES).select("store_id","store_name","city","state","store_type")
df_cust     = spark.table(T_SILVER_CUSTOMERS).select("customer_id","segment")

df_fact = (df_oi
    .join(df_orders.select("order_id","customer_id","store_id","order_date_dt","payment_method"), "order_id","inner")
    .join(df_products, "product_id","left")
    .join(df_stores,   "store_id",  "left")
    .join(df_cust,     "customer_id","left"))

df_daily = (df_fact
    .groupBy("order_date_dt","store_id","store_name","city","state","store_type","category")
    .agg(
        fsum("line_total").alias("gross_revenue"),
        countDistinct("order_id").alias("total_orders"),
        countDistinct("customer_id").alias("unique_customers"),
        fsum("quantity").alias("units_sold"),
        avg("line_total").alias("avg_line_value"),
        countDistinct(when(col("segment")=="Bronze",  col("customer_id"))).alias("bronze_customers"),
        countDistinct(when(col("segment").isin(["Gold","Platinum"]), col("customer_id"))).alias("premium_customers"),
    )
    .withColumn("gross_revenue",   fround(col("gross_revenue"),2))
    .withColumn("avg_line_value",  fround(col("avg_line_value"),2))
    .withColumn("avg_order_value", fround(col("gross_revenue")/col("total_orders"),2)))

w7  = Window.partitionBy("store_id","category").orderBy("order_date_dt").rowsBetween(-6,0)
w30 = Window.partitionBy("store_id","category").orderBy("order_date_dt").rowsBetween(-29,0)
wcum= Window.partitionBy("store_id","category").orderBy("order_date_dt").rowsBetween(Window.unboundedPreceding,0)
wlag= Window.partitionBy("store_id","category").orderBy("order_date_dt")

df_enriched = (df_daily
    .withColumn("revenue_7d_rolling",  fround(fsum("gross_revenue").over(w7),2))
    .withColumn("revenue_30d_rolling", fround(fsum("gross_revenue").over(w30),2))
    .withColumn("revenue_cumulative",  fround(fsum("gross_revenue").over(wcum),2))
    .withColumn("prev_day_revenue",    lag("gross_revenue",1).over(wlag))
    .withColumn("revenue_dod_pct_change",
        fround((col("gross_revenue")-col("prev_day_revenue"))/col("prev_day_revenue")*100,2))
    .drop("prev_day_revenue"))

df_enriched.write.format("delta").mode("overwrite").saveAsTable(T_GOLD_DAILY_SALES_MART)
print(f"Daily sales mart rows: {df_enriched.count():,}")

# COMMAND ----------

display(spark.table(T_GOLD_DAILY_SALES_MART)
    .withColumn("month", date_format(col("order_date_dt"),"yyyy-MM"))
    .groupBy("month")
    .agg(fround(fsum("gross_revenue"),2).alias("total_revenue"), fsum("total_orders").alias("total_orders"))
    .orderBy("month"))
