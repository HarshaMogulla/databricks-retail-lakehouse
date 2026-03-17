# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Platform Dashboard
# MAGIC
# MAGIC Live view of data across all layers — Bronze, Silver, Gold, Streaming, and ML.

# COMMAND ----------

from pyspark.sql.functions import (
    col, count, sum as fsum, avg, round as fround,
    max as fmax, min as fmin, lit, current_timestamp
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Record Counts by Layer

# COMMAND ----------

layer_counts = []
tables = {
    "Bronze": [
        ("customers", T_BRONZE_CUSTOMERS),
        ("products",  T_BRONZE_PRODUCTS),
        ("stores",    T_BRONZE_STORES),
        ("orders",    T_BRONZE_ORDERS),
        ("order_items", T_BRONZE_ORDER_ITEMS),
        ("inventory", T_BRONZE_INVENTORY),
        ("suppliers", T_BRONZE_SUPPLIERS),
    ],
    "Silver": [
        ("customers",   T_SILVER_CUSTOMERS),
        ("products",    T_SILVER_PRODUCTS),
        ("stores",      T_SILVER_STORES),
        ("orders",      T_SILVER_ORDERS),
        ("order_items", T_SILVER_ORDER_ITEMS),
        ("inventory",   T_SILVER_INVENTORY),
    ],
    "Gold": [
        ("customer_360",       T_GOLD_CUSTOMER_360),
        ("daily_sales_mart",   T_GOLD_DAILY_SALES_MART),
        ("inventory_kpi",      T_GOLD_INVENTORY_KPI),
        ("product_performance",T_GOLD_PRODUCT_PERFORMANCE),
    ],
}

from pyspark.sql import Row
rows = []
for layer, tbl_list in tables.items():
    for name, tbl in tbl_list:
        try:
            cnt = spark.table(tbl).count()
        except Exception:
            cnt = 0
        rows.append(Row(layer=layer, table=name, record_count=cnt))

df_counts = spark.createDataFrame(rows)
display(df_counts)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze vs Silver — Data Quality Impact
# MAGIC
# MAGIC Shows how many records survive from Bronze to Silver (dedup + validation).

# COMMAND ----------

compare_rows = []
compare_entities = [
    ("customers",   T_BRONZE_CUSTOMERS,   T_SILVER_CUSTOMERS),
    ("products",    T_BRONZE_PRODUCTS,    T_SILVER_PRODUCTS),
    ("orders",      T_BRONZE_ORDERS,      T_SILVER_ORDERS),
    ("order_items", T_BRONZE_ORDER_ITEMS, T_SILVER_ORDER_ITEMS),
    ("inventory",   T_BRONZE_INVENTORY,   T_SILVER_INVENTORY),
]

for name, bronze_t, silver_t in compare_entities:
    try:
        b_cnt = spark.table(bronze_t).count()
        s_cnt = spark.table(silver_t).count()
        dropped = b_cnt - s_cnt
        pct = round((s_cnt / b_cnt) * 100, 1) if b_cnt > 0 else 0
        compare_rows.append(Row(entity=name, bronze=b_cnt, silver=s_cnt, dropped=dropped, pass_rate_pct=pct))
    except Exception:
        pass

df_compare = spark.createDataFrame(compare_rows)
display(df_compare)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quarantined Records
# MAGIC
# MAGIC Orders that failed validation (invalid status or negative amount).

# COMMAND ----------

try:
    df_quarantine = spark.table(T_SILVER_ORDERS_QUARANTINE)
    print(f"Quarantined orders: {df_quarantine.count()}")
    display(df_quarantine.groupBy("_quarantine_reason").count().orderBy("count", ascending=False))
except Exception:
    print("No quarantine table found.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Revenue by Store

# COMMAND ----------

try:
    display(
        spark.table(T_GOLD_DAILY_SALES_MART)
        .groupBy("store_id")
        .agg(
            fround(fsum("daily_revenue"), 2).alias("total_revenue"),
            fsum("order_count").alias("total_orders"),
        )
        .orderBy("total_revenue", ascending=False)
    )
except Exception:
    print("Daily sales mart not available.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Customer Segments (RFM)

# COMMAND ----------

try:
    display(
        spark.table(T_GOLD_CUSTOMER_360)
        .groupBy("rfm_segment")
        .agg(
            count("*").alias("customers"),
            fround(avg("monetary"), 2).alias("avg_spend"),
            fround(avg("recency_days"), 0).alias("avg_recency_days"),
            fround(avg("frequency"), 1).alias("avg_orders"),
        )
        .orderBy("avg_spend", ascending=False)
    )
except Exception:
    print("Customer 360 not available.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Product ABC Classification

# COMMAND ----------

try:
    display(
        spark.table(T_GOLD_PRODUCT_PERFORMANCE)
        .groupBy("abc_class")
        .agg(
            count("*").alias("products"),
            fround(fsum("total_revenue"), 2).alias("total_revenue"),
            fround(avg("avg_unit_price"), 2).alias("avg_price"),
        )
        .orderBy("abc_class")
    )
except Exception:
    print("Product performance not available.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold — Inventory Risk

# COMMAND ----------

try:
    display(
        spark.table(T_GOLD_INVENTORY_KPI)
        .groupBy("stockout_risk")
        .agg(
            count("*").alias("product_store_combos"),
            fround(avg("days_of_supply"), 1).alias("avg_days_of_supply"),
        )
        .orderBy("stockout_risk")
    )
except Exception:
    print("Inventory KPI not available.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming — Delta Version History
# MAGIC
# MAGIC Shows how tables evolve over time with each streaming batch.

# COMMAND ----------

try:
    df_hist = (spark.sql(f"DESCRIBE HISTORY {T_SILVER_ORDERS}")
        .select("version", "timestamp", "operation", "operationMetrics")
        .orderBy("version", ascending=False)
        .limit(15))
    display(df_hist)
except Exception:
    print("Cannot read history.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming — Watermark Tracking

# COMMAND ----------

try:
    display(spark.table("retail_silver.stream_watermarks").orderBy("updated_at", ascending=False))
except Exception:
    print("No watermark table found.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Streaming — Realtime Dashboard

# COMMAND ----------

try:
    display(
        spark.table(T_GOLD_REALTIME)
        .groupBy("store_id")
        .agg(
            fsum("total_orders").alias("total_orders"),
            fround(fsum("total_revenue"), 2).alias("total_revenue"),
            fmax("last_updated").alias("last_refreshed"),
        )
        .orderBy("total_revenue", ascending=False)
    )
except Exception:
    print("Realtime dashboard not available.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ML — Churn Prediction Results

# COMMAND ----------

try:
    df_predictions = spark.table("retail_gold.ml_churn_predictions")
    total = df_predictions.count()
    churned = df_predictions.filter(col("churn_prediction") == 1).count()
    print(f"Total scored: {total} | Predicted churn: {churned} ({round(churned/total*100,1)}%)")

    display(
        df_predictions
        .groupBy("churn_risk_tier")
        .agg(
            count("*").alias("customers"),
            fround(avg("churn_probability"), 3).alias("avg_churn_prob"),
            fround(avg("monetary"), 2).alias("avg_lifetime_spend"),
        )
        .orderBy("avg_churn_prob", ascending=False)
    )
except Exception:
    print("Churn predictions not available. Run Phase 4 first.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## ML — Model Performance

# COMMAND ----------

try:
    display(
        spark.table("retail_gold.ml_experiment_runs")
        .select("model_name", "auc_roc", "f1", "precision", "recall", "cv_auc_mean", "cv_auc_std", "is_best")
        .orderBy("auc_roc", ascending=False)
    )
except Exception:
    print("Experiment runs not available. Run Phase 4 first.")
