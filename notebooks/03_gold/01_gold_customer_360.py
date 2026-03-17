# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Gold - Customer 360
# MAGIC
# MAGIC Unified customer profile: demographics + order stats + RFM scoring + top category.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, sum as fsum, avg, max as fmax, min as fmin,
    datediff, current_date, round as fround, when, lit,
    countDistinct, dense_rank
)
from pyspark.sql.window import Window

df_customers = spark.table(T_SILVER_CUSTOMERS)
df_orders    = spark.table(T_SILVER_ORDERS).filter(col("status").isin(["completed","shipped"]))
df_oi        = spark.table(T_SILVER_ORDER_ITEMS)
df_products  = spark.table(T_SILVER_PRODUCTS).select("product_id","category")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Order-Level Aggregations

# COMMAND ----------

df_order_stats = (df_orders.groupBy("customer_id").agg(
    count("order_id").alias("total_orders"),
    fsum("total_amount").alias("lifetime_value"),
    avg("total_amount").alias("avg_order_value"),
    fmax("order_date").alias("last_order_date"),
    fmin("order_date").alias("first_order_date"),
    countDistinct("store_id").alias("distinct_stores_visited"),
))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Top Category per Customer

# COMMAND ----------

df_orders_cust = df_orders.select("order_id","customer_id")
df_cat_spend = (df_oi.join(df_products, "product_id","left")
    .join(df_orders_cust, "order_id","inner")
    .groupBy("customer_id","category")
    .agg(fsum("line_total").alias("category_spend")))

window_cat = Window.partitionBy("customer_id").orderBy(col("category_spend").desc())
df_top_cat = (df_cat_spend
    .withColumn("cat_rank", dense_rank().over(window_cat))
    .filter(col("cat_rank")==1)
    .select(col("customer_id"),
            col("category").alias("top_category"),
            fround(col("category_spend"),2).alias("top_category_spend")))

# COMMAND ----------
# MAGIC %md
# MAGIC ## RFM Scoring

# COMMAND ----------

TODAY = current_date()
df_rfm_raw = (df_order_stats.select(
    col("customer_id"),
    datediff(TODAY, col("last_order_date")).alias("recency_days"),
    col("total_orders").alias("frequency"),
    fround(col("lifetime_value"),2).alias("monetary"),
))

r_p = df_rfm_raw.approxQuantile("recency_days", [0.2,0.4,0.6,0.8], 0.01)
f_p = df_rfm_raw.approxQuantile("frequency",    [0.2,0.4,0.6,0.8], 0.01)
m_p = df_rfm_raw.approxQuantile("monetary",     [0.2,0.4,0.6,0.8], 0.01)

def score_asc(c, p):   # lower value = higher score
    return (when(col(c)<=p[0],5).when(col(c)<=p[1],4)
            .when(col(c)<=p[2],3).when(col(c)<=p[3],2).otherwise(1))
def score_desc(c, p):  # higher value = higher score
    return (when(col(c)>=p[3],5).when(col(c)>=p[2],4)
            .when(col(c)>=p[1],3).when(col(c)>=p[0],2).otherwise(1))

df_rfm = (df_rfm_raw
    .withColumn("r_score", score_asc("recency_days", r_p))
    .withColumn("f_score", score_desc("frequency",   f_p))
    .withColumn("m_score", score_desc("monetary",    m_p))
    .withColumn("rfm_score", col("r_score")+col("f_score")+col("m_score"))
    .withColumn("rfm_segment",
        when(col("rfm_score")>=13, lit("Champions"))
        .when(col("rfm_score")>=10, lit("Loyal Customers"))
        .when(col("rfm_score")>=7,  lit("Potential Loyalists"))
        .when(col("rfm_score")>=4,  lit("At Risk"))
        .otherwise(lit("Lost"))))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Assemble Customer 360

# COMMAND ----------

df_c360 = (df_customers
    .join(df_order_stats, "customer_id","left")
    .join(df_rfm.select("customer_id","recency_days","frequency","monetary",
                        "r_score","f_score","m_score","rfm_score","rfm_segment"), "customer_id","left")
    .join(df_top_cat, "customer_id","left")
    .select(
        col("customer_id"), col("first_name"), col("last_name"), col("email"),
        col("city"), col("state"), col("segment").alias("crm_segment"),
        col("gender"), col("date_of_birth"), col("is_active"),
        datediff(TODAY, col("created_at").cast("date")).alias("customer_tenure_days"),
        col("created_at").alias("customer_since"),
        col("total_orders"),
        fround(col("lifetime_value"),2).alias("lifetime_value"),
        fround(col("avg_order_value"),2).alias("avg_order_value"),
        col("last_order_date"), col("first_order_date"),
        col("distinct_stores_visited"),
        col("recency_days"), col("frequency"), col("monetary"),
        col("r_score"), col("f_score"), col("m_score"),
        col("rfm_score"), col("rfm_segment"),
        col("top_category"), col("top_category_spend"),
    ))

df_c360.write.format("delta").mode("overwrite").saveAsTable(T_GOLD_CUSTOMER_360)
print(f"Customer 360 rows: {df_c360.count():,}")

# COMMAND ----------

display(spark.table(T_GOLD_CUSTOMER_360)
    .groupBy("rfm_segment")
    .agg(count("*").alias("customers"),
         fround(avg("lifetime_value"),2).alias("avg_ltv"),
         fround(avg("recency_days"),0).alias("avg_recency"))
    .orderBy("avg_ltv", ascending=False))
