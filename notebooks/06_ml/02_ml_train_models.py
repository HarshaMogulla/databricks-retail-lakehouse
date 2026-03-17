# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Churn Model Training
# MAGIC
# MAGIC Trains Logistic Regression, Random Forest, and Gradient Boosting using scikit-learn.
# MAGIC Best model serialized to `retail_gold.ml_model_registry`, metrics to `retail_gold.ml_experiment_runs`.

# COMMAND ----------

import uuid, pickle, base64
import pandas as pd
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline
from sklearn.model_selection import train_test_split, cross_val_score
from sklearn.metrics import (
    roc_auc_score, accuracy_score, f1_score,
    precision_score, recall_score, classification_report
)
from pyspark.sql.functions import current_timestamp as now
from pyspark.sql import Row

T_CHURN_FEATURES  = "retail_gold.ml_churn_features"
T_EXPERIMENT_RUNS = "retail_gold.ml_experiment_runs"
T_MODEL_REGISTRY  = "retail_gold.ml_model_registry"

FEATURE_COLS = [
    "recency_days", "frequency", "monetary",
    "r_score", "f_score", "m_score", "rfm_score",
    "total_orders", "avg_order_value", "distinct_stores_visited",
    "top_category_spend", "customer_tenure_days",
    "gender_enc", "segment_enc", "top_cat_enc",
]
LABEL_COL = "is_churned"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Experiment Tracking Table

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {T_EXPERIMENT_RUNS}")
spark.sql(f"""
    CREATE TABLE {T_EXPERIMENT_RUNS} (
        run_id      STRING,
        model_type  STRING,
        params      STRING,
        auc_roc     DOUBLE,
        accuracy    DOUBLE,
        f1          DOUBLE,
        precision   DOUBLE,
        recall      DOUBLE,
        cv_auc_mean DOUBLE,
        cv_auc_std  DOUBLE,
        trained_at  TIMESTAMP
    ) USING DELTA
""")
print(f"Tracking table ready: {T_EXPERIMENT_RUNS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Features into Pandas

# COMMAND ----------

df_spark = spark.table(T_CHURN_FEATURES).select(*FEATURE_COLS, LABEL_COL).na.drop()
pdf = df_spark.toPandas()
print(f"Dataset: {len(pdf):,} rows | churn rate: {pdf[LABEL_COL].mean()*100:.1f}%")

X = pdf[FEATURE_COLS].values
y = pdf[LABEL_COL].values

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
print(f"Train: {len(X_train):,} | Test: {len(X_test):,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helpers

# COMMAND ----------

def make_pipeline(clf):
    return Pipeline([("scaler", StandardScaler()), ("clf", clf)])

def evaluate(pipeline, X_test, y_test):
    y_pred  = pipeline.predict(X_test)
    y_proba = pipeline.predict_proba(X_test)[:, 1]
    return {
        "auc_roc":   round(float(roc_auc_score(y_test, y_proba)),       4),
        "accuracy":  round(float(accuracy_score(y_test, y_pred)),        4),
        "f1":        round(float(f1_score(y_test, y_pred, zero_division=0)), 4),
        "precision": round(float(precision_score(y_test, y_pred, zero_division=0)), 4),
        "recall":    round(float(recall_score(y_test, y_pred, zero_division=0)),    4),
    }

def model_to_b64(model):
    return base64.b64encode(pickle.dumps(model)).decode("utf-8")

def log_run(model_type, pipeline, params_str, metrics, cv_scores):
    run_id = str(uuid.uuid4())[:8]
    run_row = spark.createDataFrame([Row(
        run_id      = run_id,
        model_type  = model_type,
        params      = params_str,
        auc_roc     = metrics["auc_roc"],
        accuracy    = metrics["accuracy"],
        f1          = metrics["f1"],
        precision   = metrics["precision"],
        recall      = metrics["recall"],
        cv_auc_mean = round(float(cv_scores.mean()), 4),
        cv_auc_std  = round(float(cv_scores.std()),  4),
    )]).withColumn("trained_at", now())
    run_row.write.format("delta").mode("append").saveAsTable(T_EXPERIMENT_RUNS)
    print(f"{model_type:<25} AUC: {metrics['auc_roc']} | Acc: {metrics['accuracy']} | F1: {metrics['f1']} | CV: {cv_scores.mean():.4f}±{cv_scores.std():.4f}")
    return run_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model 1 — Logistic Regression

# COMMAND ----------

pipe_lr = make_pipeline(LogisticRegression(max_iter=500, C=10, random_state=42))
pipe_lr.fit(X_train, y_train)
metrics_lr = evaluate(pipe_lr, X_test, y_test)
cv_lr      = cross_val_score(pipe_lr, X_train, y_train, cv=5, scoring="roc_auc")
log_run("LogisticRegression", pipe_lr, "C=10, max_iter=500", metrics_lr, cv_lr)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model 2 — Random Forest

# COMMAND ----------

pipe_rf = make_pipeline(RandomForestClassifier(n_estimators=100, max_depth=6, random_state=42))
pipe_rf.fit(X_train, y_train)
metrics_rf = evaluate(pipe_rf, X_test, y_test)
cv_rf      = cross_val_score(pipe_rf, X_train, y_train, cv=5, scoring="roc_auc")
log_run("RandomForest", pipe_rf, "n_estimators=100, max_depth=6", metrics_rf, cv_rf)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Model 3 — Gradient Boosting

# COMMAND ----------

pipe_gb = make_pipeline(GradientBoostingClassifier(n_estimators=100, max_depth=4, learning_rate=0.1, random_state=42))
pipe_gb.fit(X_train, y_train)
metrics_gb = evaluate(pipe_gb, X_test, y_test)
cv_gb      = cross_val_score(pipe_gb, X_train, y_train, cv=5, scoring="roc_auc")
log_run("GradientBoosting", pipe_gb, "n_estimators=100, max_depth=4, lr=0.1", metrics_gb, cv_gb)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare & Select Best Model

# COMMAND ----------

results = [
    {"model_type": "LogisticRegression", "metrics": metrics_lr, "pipeline": pipe_lr},
    {"model_type": "RandomForest",       "metrics": metrics_rf, "pipeline": pipe_rf},
    {"model_type": "GradientBoosting",   "metrics": metrics_gb, "pipeline": pipe_gb},
]
best = max(results, key=lambda x: x["metrics"]["auc_roc"])

print(f"\n{'='*60}")
print(f"Best model : {best['model_type']}")
for k, v in best["metrics"].items():
    print(f"  {k:<12}: {v}")
print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Serialize Best Model → Delta Registry
# MAGIC
# MAGIC Model is pickled and stored as base64 string — no filesystem path needed.

# COMMAND ----------

model_b64 = model_to_b64(best["pipeline"])
print(f"Serialized model size: {len(model_b64):,} chars")

registry_row = spark.createDataFrame([Row(
    model_name = "churn_prediction_model",
    model_type = best["model_type"],
    model_b64  = model_b64,
    auc_roc    = float(best["metrics"]["auc_roc"]),
    accuracy   = float(best["metrics"]["accuracy"]),
    f1         = float(best["metrics"]["f1"]),
    stage      = "Production",
)])

(registry_row.withColumn("registered_at", now())
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(T_MODEL_REGISTRY))

print(f"Registry updated → {T_MODEL_REGISTRY}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## All Run Results

# COMMAND ----------

display(spark.table(T_EXPERIMENT_RUNS).orderBy("auc_roc", ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Feature Importance (Tree Models)

# COMMAND ----------

tree_best = max(
    [r for r in results if r["model_type"] in ("RandomForest","GradientBoosting")],
    key=lambda x: x["metrics"]["auc_roc"]
)
importances = tree_best["pipeline"].named_steps["clf"].feature_importances_
ranked = sorted(zip(FEATURE_COLS, importances), key=lambda x: -x[1])

print(f"\nFeature importances ({tree_best['model_type']}):")
for feat, imp in ranked:
    bar = "█" * int(imp * 60)
    print(f"  {feat:<30} {imp:.4f}  {bar}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Classification Report (Best Model)

# COMMAND ----------

y_pred = best["pipeline"].predict(X_test)
print(classification_report(y_test, y_pred, target_names=["Active","Churned"]))
