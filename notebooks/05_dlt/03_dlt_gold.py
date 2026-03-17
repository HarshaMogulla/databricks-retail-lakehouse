# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # DLT Pipeline — Gold Layer
# MAGIC
# MAGIC Reads Silver DLT tables → produces business KPI marts.
# MAGIC

# COMMAND ----------

import dlt
from pyspark.sql.functions import (
    col, count, sum as fsum, avg, max as fmax, min as fmin,
    datediff, current_date, round as fround, when, lit,
    countDistinct, dense_rank, percent_rank, date_format,
    lag
)
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Daily Sales Mart

# COMMAND ----------

@dlt.table(
    name="gold_daily_sales_mart",
    comment="Day × Store × Category grain with rolling 7d/30d windows and day-over-day % change.",
    table_properties={"quality": "gold"}
)
def gold_daily_sales_mart():
    df_orders   = dlt.read("silver_orders").filter(col("status").isin(["completed","shipped"]))
    df_oi       = dlt.read("silver_order_items")
    df_products = dlt.read("silver_products").select("product_id","category","subcategory")
    df_stores   = dlt.read("silver_stores").select("store_id","store_name","city","state","store_type")
    df_cust     = dlt.read("silver_customers").select("customer_id","segment")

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
            countDistinct(when(col("segment")=="Bronze", col("customer_id"))).alias("bronze_customers"),
            countDistinct(when(col("segment").isin(["Gold","Platinum"]), col("customer_id"))).alias("premium_customers"),
        )
        .withColumn("gross_revenue",   fround(col("gross_revenue"),2))
        .withColumn("avg_line_value",  fround(col("avg_line_value"),2))
        .withColumn("avg_order_value", fround(col("gross_revenue")/col("total_orders"),2)))

    w7   = Window.partitionBy("store_id","category").orderBy("order_date_dt").rowsBetween(-6,0)
    w30  = Window.partitionBy("store_id","category").orderBy("order_date_dt").rowsBetween(-29,0)
    wcum = Window.partitionBy("store_id","category").orderBy("order_date_dt").rowsBetween(Window.unboundedPreceding,0)
    wlag = Window.partitionBy("store_id","category").orderBy("order_date_dt")

    return (df_daily
        .withColumn("revenue_7d_rolling",  fround(fsum("gross_revenue").over(w7),2))
        .withColumn("revenue_30d_rolling", fround(fsum("gross_revenue").over(w30),2))
        .withColumn("revenue_cumulative",  fround(fsum("gross_revenue").over(wcum),2))
        .withColumn("prev_day_revenue",    lag("gross_revenue",1).over(wlag))
        .withColumn("revenue_dod_pct_change",
            fround((col("gross_revenue")-col("prev_day_revenue"))/col("prev_day_revenue")*100,2))
        .drop("prev_day_revenue"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Product Performance

# COMMAND ----------

@dlt.table(
    name="gold_product_performance",
    comment="Revenue rank, ABC classification, gross margin analysis per product.",
    table_properties={"quality": "gold"}
)
def gold_product_performance():
    df_oi       = dlt.read("silver_order_items")
    df_orders   = dlt.read("silver_orders").filter(col("status").isin(["completed","shipped"])).select("order_id","customer_id")
    df_products = dlt.read("silver_products")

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

    return (df_perf
        .withColumn("revenue_rank_global",   dense_rank().over(w_global))
        .withColumn("revenue_rank_category", dense_rank().over(w_cat))
        .withColumn("revenue_percentile",    fround(percent_rank().over(w_pct)*100,1))
        .withColumn("abc_class",
            when(col("revenue_percentile")>=80, lit("A"))
            .when(col("revenue_percentile")>=50, lit("B"))
            .otherwise(lit("C"))))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Inventory KPI

# COMMAND ----------

@dlt.table(
    name="gold_inventory_kpi",
    comment="Days-of-supply, stockout risk tiers, overstock detection.",
    table_properties={"quality": "gold"}
)
def gold_inventory_kpi():
    LOOKBACK_DAYS = 90
    df_inventory = dlt.read("silver_inventory")
    df_orders    = dlt.read("silver_orders").filter(col("status").isin(["completed","shipped"]))
    df_oi        = dlt.read("silver_order_items")
    df_products  = dlt.read("silver_products").select("product_id","product_name","category","subcategory","brand","price","cost")
    df_stores    = dlt.read("silver_stores").select("store_id","store_name","city","state")

    df_velocity = (df_oi
        .join(df_orders.select("order_id","store_id","order_date_dt"), "order_id","inner")
        .filter(datediff(current_date(), col("order_date_dt")) <= LOOKBACK_DAYS)
        .groupBy("product_id","store_id")
        .agg(fsum("quantity").alias(f"units_{LOOKBACK_DAYS}d"))
        .withColumn("daily_velocity",   fround(col(f"units_{LOOKBACK_DAYS}d")/LOOKBACK_DAYS,3))
        .withColumn("monthly_velocity", fround(col("daily_velocity")*30,1)))

    return (df_inventory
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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Customer 360

# COMMAND ----------

@dlt.table(
    name="gold_customer_360",
    comment="Unified customer profile: demographics + order stats + RFM scoring + top category.",
    table_properties={"quality": "gold"}
)
def gold_customer_360():
    df_customers = dlt.read("silver_customers")
    df_orders    = dlt.read("silver_orders").filter(col("status").isin(["completed","shipped"]))
    df_oi        = dlt.read("silver_order_items")
    df_products  = dlt.read("silver_products").select("product_id","category")

    df_order_stats = (df_orders.groupBy("customer_id").agg(
        count("order_id").alias("total_orders"),
        fsum("total_amount").alias("lifetime_value"),
        avg("total_amount").alias("avg_order_value"),
        fmax("order_date_dt").alias("last_order_date"),
        fmin("order_date_dt").alias("first_order_date"),
        countDistinct("store_id").alias("distinct_stores_visited"),
    ))

    df_cat_spend = (df_oi
        .join(df_products, "product_id","left")
        .join(df_orders.select("order_id","customer_id"), "order_id","inner")
        .groupBy("customer_id","category")
        .agg(fsum("line_total").alias("category_spend")))

    window_cat = Window.partitionBy("customer_id").orderBy(col("category_spend").desc())
    df_top_cat = (df_cat_spend
        .withColumn("cat_rank", dense_rank().over(window_cat))
        .filter(col("cat_rank")==1)
        .select(col("customer_id"),
                col("category").alias("top_category"),
                fround(col("category_spend"),2).alias("top_category_spend")))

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

    def score_asc(c, p):
        return (when(col(c)<=p[0],5).when(col(c)<=p[1],4)
                .when(col(c)<=p[2],3).when(col(c)<=p[3],2).otherwise(1))
    def score_desc(c, p):
        return (when(col(c)>=p[3],5).when(col(c)>=p[2],4)
                .when(col(c)>=p[1],3).when(col(c)>=p[0],2).otherwise(1))

    df_rfm = (df_rfm_raw
        .withColumn("r_score",    score_asc("recency_days", r_p))
        .withColumn("f_score",    score_desc("frequency",   f_p))
        .withColumn("m_score",    score_desc("monetary",    m_p))
        .withColumn("rfm_score",  col("r_score")+col("f_score")+col("m_score"))
        .withColumn("rfm_segment",
            when(col("rfm_score")>=13, lit("Champions"))
            .when(col("rfm_score")>=10, lit("Loyal Customers"))
            .when(col("rfm_score")>=7,  lit("Potential Loyalists"))
            .when(col("rfm_score")>=4,  lit("At Risk"))
            .otherwise(lit("Lost"))))

    return (df_customers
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
