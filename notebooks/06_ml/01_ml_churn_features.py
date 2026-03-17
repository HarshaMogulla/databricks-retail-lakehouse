# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Churn Feature Engineering
# MAGIC
# MAGIC Builds `retail_gold.ml_churn_features` from the Customer 360 gold table.
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import (
    col, when, lit, datediff, current_date,
    isnan, isnull, coalesce
)
from pyspark.sql.types import IntegerType, DoubleType

T_CHURN_FEATURES = "retail_gold.ml_churn_features"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Gold Customer 360

# COMMAND ----------

df_c360 = spark.table(T_GOLD_CUSTOMER_360)
print(f"Customer 360 rows: {df_c360.count():,}")
df_c360.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Churn Label & Filter Active Customers

# COMMAND ----------

# Only customers who have placed at least one order (recency_days not null)
df_active = (df_c360
    .filter(col("recency_days").isNotNull())
    .filter(col("total_orders").isNotNull())
)

# Use a dynamic threshold so both classes exist.
# Try 90 days first; if it produces only one class, fall back to the 60th percentile.
FIXED_THRESHOLD = 90
pct60 = df_active.approxQuantile("recency_days", [0.60], 0.01)[0]

# Check class balance at fixed threshold
n_churned_fixed = df_active.filter(col("recency_days") > FIXED_THRESHOLD).count()
n_total         = df_active.count()
n_active_fixed  = n_total - n_churned_fixed

if n_churned_fixed == 0 or n_active_fixed == 0:
    CHURN_THRESHOLD = round(pct60, 1)
    print(f"Fixed threshold ({FIXED_THRESHOLD}d) produces only one class → using 60th-percentile threshold: {CHURN_THRESHOLD}d")
else:
    CHURN_THRESHOLD = FIXED_THRESHOLD
    print(f"Using fixed threshold: {CHURN_THRESHOLD}d")

df_labeled = df_active.withColumn(
    "is_churned", when(col("recency_days") > CHURN_THRESHOLD, lit(1)).otherwise(lit(0))
)

churn_count  = df_labeled.filter(col("is_churned") == 1).count()
active_count = df_labeled.filter(col("is_churned") == 0).count()
print(f"Total labeled: {n_total:,} | Churned: {churn_count:,} ({churn_count/n_total*100:.1f}%) | Active: {active_count:,} ({active_count/n_total*100:.1f}%)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Encode Categorical Features

# COMMAND ----------

# Gender encoding
df_enc = (df_labeled
    .withColumn("gender_enc",
        when(col("gender") == "Male",   lit(0))
        .when(col("gender") == "Female", lit(1))
        .otherwise(lit(2))
    )
    # CRM segment encoding (Bronze < Silver < Gold < Platinum)
    .withColumn("segment_enc",
        when(col("crm_segment") == "Bronze",   lit(0))
        .when(col("crm_segment") == "Silver",  lit(1))
        .when(col("crm_segment") == "Gold",    lit(2))
        .when(col("crm_segment") == "Platinum",lit(3))
        .otherwise(lit(0))
    )
    # Top category hashing (simple ordinal — model agnostic)
    .withColumn("top_cat_enc",
        when(col("top_category") == "Electronics",   lit(0))
        .when(col("top_category") == "Clothing",     lit(1))
        .when(col("top_category") == "Home & Garden",lit(2))
        .when(col("top_category") == "Sports",       lit(3))
        .when(col("top_category") == "Beauty",       lit(4))
        .when(col("top_category") == "Books",        lit(5))
        .when(col("top_category") == "Toys",         lit(6))
        .when(col("top_category") == "Food",         lit(7))
        .otherwise(lit(8))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Select & Clean Final Feature Table

# COMMAND ----------

FEATURE_COLS = [
    "customer_id",
    # Label
    "is_churned",
    # RFM raw
    "recency_days", "frequency", "monetary",
    # RFM scores
    "r_score", "f_score", "m_score", "rfm_score",
    # Order stats
    "total_orders", "avg_order_value", "distinct_stores_visited",
    "top_category_spend",
    # Tenure
    "customer_tenure_days",
    # Encoded categoricals
    "gender_enc", "segment_enc", "top_cat_enc",
    # For reference (not fed to model)
    "rfm_segment", "crm_segment", "top_category",
    "first_name", "last_name", "email",
]

df_features = (df_enc
    .select(*FEATURE_COLS)
    # Fill nulls for numeric features with medians/zeros
    .withColumn("avg_order_value",        coalesce(col("avg_order_value"),        lit(0.0)))
    .withColumn("distinct_stores_visited",coalesce(col("distinct_stores_visited"),lit(0)))
    .withColumn("top_category_spend",     coalesce(col("top_category_spend"),     lit(0.0)))
    .withColumn("customer_tenure_days",   coalesce(col("customer_tenure_days"),   lit(0)))
    .withColumn("top_cat_enc",            coalesce(col("top_cat_enc"),            lit(8)))
)

print(f"Feature table shape: {df_features.count():,} rows × {len(FEATURE_COLS)} cols")
df_features.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Feature Table

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS retail_gold")

(df_features.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(T_CHURN_FEATURES))

print(f"Saved {df_features.count():,} rows → {T_CHURN_FEATURES}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quick Stats

# COMMAND ----------

display(df_features.groupBy("is_churned").count().orderBy("is_churned"))

# COMMAND ----------

display(df_features.select(
    "recency_days","frequency","monetary",
    "r_score","f_score","m_score","rfm_score",
    "avg_order_value","customer_tenure_days"
).summary("count","mean","stddev","min","25%","50%","75%","max"))
