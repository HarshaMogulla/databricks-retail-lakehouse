# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Churn Scoring — Batch Inference
# MAGIC
# MAGIC Loads the best sklearn model (stored as base64 in `retail_gold.ml_model_registry`),
# MAGIC scores every customer in the feature table, and writes predictions to Delta.
# MAGIC

# COMMAND ----------

import pickle, base64
import pandas as pd
import numpy as np
from pyspark.sql.functions import col, when, lit, round as fround, current_timestamp

T_CHURN_FEATURES    = "retail_gold.ml_churn_features"
T_CHURN_PREDICTIONS = "retail_gold.ml_churn_predictions"
T_MODEL_REGISTRY    = "retail_gold.ml_model_registry"

FEATURE_COLS = [
    "recency_days", "frequency", "monetary",
    "r_score", "f_score", "m_score", "rfm_score",
    "total_orders", "avg_order_value", "distinct_stores_visited",
    "top_category_spend", "customer_tenure_days",
    "gender_enc", "segment_enc", "top_cat_enc",
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Model from Delta Registry

# COMMAND ----------

registry_row = (spark.table(T_MODEL_REGISTRY)
    .filter("stage = 'Production' AND model_name = 'churn_prediction_model'")
    .orderBy("registered_at", ascending=False)
    .limit(1)
    .collect())

if not registry_row:
    raise ValueError(f"No Production model in {T_MODEL_REGISTRY}. Run 02_ml_train_models first.")

model_type = registry_row[0]["model_type"]
auc_roc    = registry_row[0]["auc_roc"]
model_b64  = registry_row[0]["model_b64"]

model = pickle.loads(base64.b64decode(model_b64.encode("utf-8")))
print(f"Loaded {model_type} model (AUC-ROC: {auc_roc}) from {T_MODEL_REGISTRY}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Feature Table & Score

# COMMAND ----------

df_features = spark.table(T_CHURN_FEATURES).na.fill(0)
pdf = df_features.toPandas()
print(f"Scoring {len(pdf):,} customers...")

X = pdf[FEATURE_COLS].values
pdf["churn_probability"] = model.predict_proba(X)[:, 1].round(4)
pdf["churn_prediction"]  = model.predict(X).astype(int)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assign Risk Tier & Build Output

# COMMAND ----------

def risk_tier(prob):
    if prob >= 0.75: return "Critical"
    if prob >= 0.50: return "High"
    if prob >= 0.25: return "Medium"
    return "Low"

pdf["churn_risk_tier"] = pdf["churn_probability"].apply(risk_tier)

OUTPUT_COLS = [
    "customer_id", "first_name", "last_name", "email",
    "churn_probability", "churn_prediction", "churn_risk_tier",
    "is_churned",
    "recency_days", "frequency", "monetary",
    "r_score", "f_score", "m_score", "rfm_score", "rfm_segment",
    "crm_segment", "top_category", "top_category_spend",
    "total_orders", "avg_order_value",
    "customer_tenure_days", "distinct_stores_visited",
]

pdf_out = pdf[[c for c in OUTPUT_COLS if c in pdf.columns]]

# Convert back to Spark and add scored_at timestamp
df_out = (spark.createDataFrame(pdf_out)
    .withColumn("scored_at", current_timestamp()))

print(f"Scored {df_out.count():,} customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Save Predictions to Delta

# COMMAND ----------

(df_out.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(T_CHURN_PREDICTIONS))

print(f"Saved → {T_CHURN_PREDICTIONS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Churn Risk Summary

# COMMAND ----------

display(df_out
    .groupBy("churn_risk_tier")
    .count()
    .orderBy("count", ascending=False))

# COMMAND ----------

display(df_out
    .groupBy("churn_risk_tier", "rfm_segment")
    .count()
    .orderBy("churn_risk_tier", "count", ascending=[True, False]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top 20 High-Risk Customers

# COMMAND ----------

display(df_out
    .filter(col("churn_risk_tier").isin(["Critical", "High"]))
    .orderBy(col("churn_probability").desc())
    .select(
        "customer_id", "first_name", "last_name", "email",
        "churn_probability", "churn_risk_tier",
        "recency_days", "frequency", "monetary",
        "rfm_segment", "crm_segment", "top_category"
    )
    .limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Avg Churn Probability by RFM Segment

# COMMAND ----------

from pyspark.sql.functions import avg, count

display(df_out
    .groupBy("rfm_segment")
    .agg(
        fround(avg("churn_probability"), 4).alias("avg_churn_prob"),
        count("customer_id").alias("customer_count"),
    )
    .orderBy(col("avg_churn_prob").desc()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Churn Rate by CRM Segment

# COMMAND ----------

display(df_out
    .groupBy("crm_segment", "churn_risk_tier")
    .count()
    .orderBy("crm_segment", "churn_risk_tier"))
