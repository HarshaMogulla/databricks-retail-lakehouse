# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # DLT Pipeline — Silver Layer
# MAGIC
# MAGIC Reads Bronze DLT tables → applies type casting, standardisation, deduplication.
# MAGIC Uses `@dlt.expect_or_drop` to quarantine bad records automatically.
# MAGIC

# COMMAND ----------

import dlt
from pyspark.sql.functions import (
    col, trim, to_date, to_timestamp, when, lit,
    lower, row_number, current_timestamp, round as fround
)
from pyspark.sql.types import DoubleType, IntegerType, BooleanType
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Customers

# COMMAND ----------

@dlt.table(
    name="silver_customers",
    comment="Deduplicated, type-cast customers. Nulls in key fields dropped.",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_email",       "email IS NOT NULL AND email LIKE '%@%'")
@dlt.expect("valid_segment",             "segment IN ('Bronze','Silver','Gold','Platinum')")
def silver_customers():
    window_dedup = Window.partitionBy("customer_id").orderBy(col("_ingested_at").desc())
    return (dlt.read("bronze_customers")
        .withColumn("_rn", row_number().over(window_dedup))
        .filter(col("_rn") == 1).drop("_rn")
        .select(
            col("customer_id"),
            trim(col("first_name")).alias("first_name"),
            trim(col("last_name")).alias("last_name"),
            lower(trim(col("email"))).alias("email"),
            trim(col("phone")).alias("phone"),
            trim(col("city")).alias("city"),
            trim(col("state")).alias("state"),
            trim(col("zip_code")).alias("zip_code"),
            trim(col("country")).alias("country"),
            trim(col("gender")).alias("gender"),
            to_date(col("date_of_birth"), "yyyy-MM-dd").alias("date_of_birth"),
            trim(col("segment")).alias("segment"),
            to_timestamp(col("created_at")).alias("created_at"),
            when(col("is_active")=="True", lit(True))
                .when(col("is_active")=="False", lit(False))
                .otherwise(lit(None)).cast(BooleanType()).alias("is_active"),
            col("_ingested_at"),
            current_timestamp().alias("_silver_processed_at"),
        ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Products

# COMMAND ----------

@dlt.table(
    name="silver_products",
    comment="Validated products. Rows where price < cost are dropped.",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_product_id",  "product_id IS NOT NULL")
@dlt.expect_or_drop("positive_price",    "CAST(price AS DOUBLE) > 0")
@dlt.expect_or_drop("price_above_cost",  "CAST(price AS DOUBLE) >= CAST(cost AS DOUBLE)")
def silver_products():
    window_dedup = Window.partitionBy("product_id").orderBy(col("_ingested_at").desc())
    return (dlt.read("bronze_products")
        .withColumn("_rn", row_number().over(window_dedup))
        .filter(col("_rn") == 1).drop("_rn")
        .select(
            col("product_id"),
            trim(col("product_name")).alias("product_name"),
            trim(col("category")).alias("category"),
            trim(col("subcategory")).alias("subcategory"),
            trim(col("brand")).alias("brand"),
            trim(col("sku")).alias("sku"),
            col("cost").cast(DoubleType()).alias("cost"),
            col("price").cast(DoubleType()).alias("price"),
            col("weight_kg").cast(DoubleType()).alias("weight_kg"),
            col("supplier_id"),
            when(col("is_active")=="True", lit(True))
                .when(col("is_active")=="False", lit(False))
                .otherwise(lit(None)).cast(BooleanType()).alias("is_active"),
            to_timestamp(col("created_at")).alias("created_at"),
            fround((col("price").cast(DoubleType()) - col("cost").cast(DoubleType()))
                   / col("price").cast(DoubleType()) * 100, 2).alias("margin_pct"),
            col("_ingested_at"),
            current_timestamp().alias("_silver_processed_at"),
        ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Stores

# COMMAND ----------

@dlt.table(
    name="silver_stores",
    comment="Validated stores.",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_store_id", "store_id IS NOT NULL")
def silver_stores():
    window_dedup = Window.partitionBy("store_id").orderBy(col("_ingested_at").desc())
    return (dlt.read("bronze_stores")
        .withColumn("_rn", row_number().over(window_dedup))
        .filter(col("_rn") == 1).drop("_rn")
        .select(
            col("store_id"),
            trim(col("store_name")).alias("store_name"),
            trim(col("store_type")).alias("store_type"),
            trim(col("city")).alias("city"),
            trim(col("state")).alias("state"),
            trim(col("country")).alias("country"),
            col("sqft").cast(IntegerType()).alias("sqft"),
            trim(col("manager")).alias("manager"),
            to_timestamp(col("opened_date")).alias("opened_date"),
            col("_ingested_at"),
            current_timestamp().alias("_silver_processed_at"),
        ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Orders (with quarantine)

# COMMAND ----------

VALID_STATUSES = ["completed","shipped","processing","cancelled","returned","pending"]

@dlt.table(
    name="silver_orders",
    comment="Valid orders only. Invalid status or negative amount rows are dropped to quarantine.",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_order_id",    "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("positive_amount",   "CAST(total_amount AS DOUBLE) > 0")
@dlt.expect_or_drop("valid_status",
    "status IN ('completed','shipped','processing','cancelled','returned','pending')")
def silver_orders():
    window_dedup = Window.partitionBy("order_id").orderBy(col("_ingested_at").desc())
    return (dlt.read("bronze_orders")
        .withColumn("_rn", row_number().over(window_dedup))
        .filter(col("_rn") == 1).drop("_rn")
        .select(
            col("order_id"),
            col("customer_id"),
            col("store_id"),
            to_timestamp(col("order_date")).alias("order_date"),
            to_date(col("order_date"), "yyyy-MM-dd").alias("order_date_dt"),
            lower(trim(col("status"))).alias("status"),
            col("total_amount").cast(DoubleType()).alias("total_amount"),
            trim(col("payment_method")).alias("payment_method"),
            col("shipping_address"),
            to_timestamp(col("created_at")).alias("created_at"),
            col("_ingested_at"),
            current_timestamp().alias("_silver_processed_at"),
        ))

# COMMAND ----------

@dlt.table(
    name="silver_orders_quarantine",
    comment="Orders dropped by quality checks — for investigation.",
    table_properties={"quality": "quarantine"}
)
@dlt.expect_or_drop("is_bad_record",
    "order_id IS NULL OR customer_id IS NULL OR CAST(total_amount AS DOUBLE) <= 0 OR "
    "status NOT IN ('completed','shipped','processing','cancelled','returned','pending')")
def silver_orders_quarantine():
    return (dlt.read("bronze_orders")
        .withColumn("_quarantine_reason",
            when(col("order_id").isNull(),      lit("null_order_id"))
            .when(col("customer_id").isNull(),   lit("null_customer_id"))
            .when(col("total_amount").cast(DoubleType()) <= 0, lit("non_positive_amount"))
            .otherwise(lit("invalid_status")))
        .withColumn("_quarantined_at", current_timestamp()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Order Items

# COMMAND ----------

@dlt.table(
    name="silver_order_items",
    comment="Validated, type-cast order line items.",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_order_item_id", "order_item_id IS NOT NULL")
@dlt.expect_or_drop("positive_quantity",   "CAST(quantity AS INT) > 0")
@dlt.expect_or_drop("positive_price",      "CAST(unit_price AS DOUBLE) > 0")
def silver_order_items():
    return (dlt.read("bronze_order_items")
        .select(
            col("order_item_id"),
            col("order_id"),
            col("product_id"),
            col("quantity").cast(IntegerType()).alias("quantity"),
            col("unit_price").cast(DoubleType()).alias("unit_price"),
            col("discount").cast(DoubleType()).alias("discount"),
            col("line_total").cast(DoubleType()).alias("line_total"),
            col("_ingested_at"),
            current_timestamp().alias("_silver_processed_at"),
        ))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Inventory

# COMMAND ----------

@dlt.table(
    name="silver_inventory",
    comment="Validated inventory with reorder flags.",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("valid_product_id",   "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_store_id",     "store_id IS NOT NULL")
@dlt.expect_or_drop("non_negative_qty",   "CAST(qty_on_hand AS INT) >= 0")
def silver_inventory():
    return (dlt.read("bronze_inventory")
        .select(
            col("product_id"),
            col("store_id"),
            col("qty_on_hand").cast(IntegerType()).alias("qty_on_hand"),
            col("reorder_point").cast(IntegerType()).alias("reorder_point"),
            col("reorder_qty").cast(IntegerType()).alias("reorder_qty"),
            when(col("below_reorder")=="True", lit(True))
                .when(col("below_reorder")=="False", lit(False))
                .otherwise(lit(False)).cast(BooleanType()).alias("below_reorder"),
            to_date(col("last_restocked_date"), "yyyy-MM-dd").alias("last_restocked_date"),
            col("_ingested_at"),
            current_timestamp().alias("_silver_processed_at"),
        ))
