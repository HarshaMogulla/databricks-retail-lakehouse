# Databricks notebook source

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC # 00 - Setup: Create Databases
# MAGIC
# MAGIC Creates 3 managed Delta databases. No filesystem access needed.
# MAGIC **Run once before any other notebook.**

# COMMAND ----------

spark.sql("CREATE DATABASE IF NOT EXISTS retail_bronze COMMENT 'Raw ingested data'")
spark.sql("CREATE DATABASE IF NOT EXISTS retail_silver COMMENT 'Cleaned and validated data'")
spark.sql("CREATE DATABASE IF NOT EXISTS retail_gold   COMMENT 'Business marts and KPI tables'")

print("Databases ready:")
display(spark.sql("SHOW DATABASES LIKE 'retail_*'"))
