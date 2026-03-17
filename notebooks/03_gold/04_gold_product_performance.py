# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold - Product Performance
# MAGIC
# MAGIC Revenue rank, ABC classification, gross margin analysis.

# COMMAND ----------

from pyspark.sql.functions import (
    col, sum as fsum, count, countDistinct, avg,
    round as fround, dense_rank, percent_rank, when, lit
)
from pyspark.sql.window import Window

df_oi       = spark.table(T_SILVER_ORDER_ITEMS)
df_orders   = spark.table(T_SILVER_ORDERS).filter(col("status").isin(["completed","shipped"])).select("order_id","customer_id")
df_products = spark.table(T_SILVER_PRODUCTS)

df_sales = (df_oi
    .join(df_orders, "order_id","inner")
    .groupBy("product_id")
    .agg(
        fsum("line_total").alias("total_revenue"),
        fsum("quantity").alias("units_sold"),
        count("order_id").alias("order_count"),
        countDistinct("customer_id").alias("unique_buyers"),
        avg("discount").alias("avg_discount"),
    ))

df_perf = (df_sales
    .join(df_products.select("product_id","product_name","category","subcategory","brand","price","cost","is_active"), "product_id","inner")
    .withColumn("total_revenue",    fround(col("total_revenue"),2))
    .withColumn("total_cost",       fround(col("cost")*col("units_sold"),2))
    .withColumn("gross_profit",     fround(col("total_revenue")-col("cost")*col("units_sold"),2))
    .withColumn("gross_margin_pct", fround(col("gross_profit")/col("total_revenue")*100,2))
    .withColumn("revenue_per_unit", fround(col("total_revenue")/col("units_sold"),2)))

w_global = Window.orderBy(col("total_revenue").desc())
w_cat    = Window.partitionBy("category").orderBy(col("total_revenue").desc())
w_pct    = Window.orderBy(col("total_revenue").desc())

df_ranked = (df_perf
    .withColumn("revenue_rank_global",   dense_rank().over(w_global))
    .withColumn("revenue_rank_category", dense_rank().over(w_cat))
    .withColumn("revenue_percentile",    fround(percent_rank().over(w_pct)*100,1))
    .withColumn("abc_class",
        when(col("revenue_percentile")>=80, lit("A"))
        .when(col("revenue_percentile")>=50, lit("B"))
        .otherwise(lit("C"))))

df_ranked.write.format("delta").mode("overwrite").saveAsTable(T_GOLD_PRODUCT_PERFORMANCE)
print(f"Product performance rows: {df_ranked.count():,}")

# COMMAND ----------

print("Top 10 Products:")
display(spark.table(T_GOLD_PRODUCT_PERFORMANCE)
    .select("revenue_rank_global","product_name","category","total_revenue","gross_margin_pct","abc_class")
    .orderBy("revenue_rank_global").limit(10))

# COMMAND ----------

display(spark.table(T_GOLD_PRODUCT_PERFORMANCE)
    .groupBy("abc_class")
    .agg(count("*").alias("products"), fround(fsum("total_revenue"),2).alias("total_revenue"))
    .orderBy("abc_class"))
