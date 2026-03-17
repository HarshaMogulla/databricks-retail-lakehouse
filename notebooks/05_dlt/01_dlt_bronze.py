# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # DLT Pipeline — Bronze Layer
# MAGIC
# MAGIC Reads from source landing tables → creates Bronze DLT tables with audit columns.
# MAGIC

# COMMAND ----------

import dlt
from pyspark.sql.functions import current_timestamp, lit, col
import uuid

# Source table names — hive_metastore prefix required when pipeline uses Unity Catalog
SRC_CUSTOMERS   = "hive_metastore.retail_bronze.src_customers"
SRC_PRODUCTS    = "hive_metastore.retail_bronze.src_products"
SRC_STORES      = "hive_metastore.retail_bronze.src_stores"
SRC_ORDERS      = "hive_metastore.retail_bronze.src_orders"
SRC_ORDER_ITEMS = "hive_metastore.retail_bronze.src_order_items"
SRC_INVENTORY   = "hive_metastore.retail_bronze.src_inventory"
SRC_SUPPLIERS   = "hive_metastore.retail_bronze.src_suppliers"

# COMMAND ----------

@dlt.table(
    name="bronze_customers",
    comment="Raw customer records from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect("valid_email",       "email IS NOT NULL AND email LIKE '%@%'")
def bronze_customers():
    return (spark.table(SRC_CUSTOMERS)
        .select("customer_id","first_name","last_name","email","phone",
                "address","city","state","zip_code","country",
                "gender","date_of_birth","segment","created_at","is_active")
        .withColumn("_ingested_at",   current_timestamp())
        .withColumn("_source_table",  lit(SRC_CUSTOMERS)))

# COMMAND ----------

@dlt.table(
    name="bronze_products",
    comment="Raw product records from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_product_id", "product_id IS NOT NULL")
@dlt.expect("valid_price",      "price IS NOT NULL")
def bronze_products():
    return (spark.table(SRC_PRODUCTS)
        .select("product_id","product_name","category","subcategory","brand",
                "sku","cost","price","weight_kg","supplier_id","is_active","created_at")
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_table", lit(SRC_PRODUCTS)))

# COMMAND ----------

@dlt.table(
    name="bronze_stores",
    comment="Raw store records from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_store_id", "store_id IS NOT NULL")
def bronze_stores():
    return (spark.table(SRC_STORES)
        .select("store_id","store_name","city","state","country",
                "store_type","opened_date","sqft","manager")
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_table", lit(SRC_STORES)))

# COMMAND ----------

@dlt.table(
    name="bronze_orders",
    comment="Raw order records from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_order_id",    "order_id IS NOT NULL")
@dlt.expect("valid_customer_id", "customer_id IS NOT NULL")
def bronze_orders():
    return (spark.table(SRC_ORDERS)
        .select("order_id","customer_id","store_id","order_date",
                "status","total_amount","payment_method","shipping_address","created_at")
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_table", lit(SRC_ORDERS)))

# COMMAND ----------

@dlt.table(
    name="bronze_order_items",
    comment="Raw order line items from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_order_item_id", "order_item_id IS NOT NULL")
@dlt.expect("valid_order_id",      "order_id IS NOT NULL")
def bronze_order_items():
    return (spark.table(SRC_ORDER_ITEMS)
        .select("order_item_id","order_id","product_id","quantity","unit_price","discount","line_total")
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_table", lit(SRC_ORDER_ITEMS)))

# COMMAND ----------

@dlt.table(
    name="bronze_inventory",
    comment="Raw inventory records from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_product_id", "product_id IS NOT NULL")
@dlt.expect("valid_store_id",   "store_id IS NOT NULL")
def bronze_inventory():
    return (spark.table(SRC_INVENTORY)
        .select("product_id","store_id","qty_on_hand","reorder_point",
                "reorder_qty","below_reorder","last_restocked_date")
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_table", lit(SRC_INVENTORY)))

# COMMAND ----------

@dlt.table(
    name="bronze_suppliers",
    comment="Raw supplier records from source.",
    table_properties={"quality": "bronze"}
)
@dlt.expect("valid_supplier_id", "supplier_id IS NOT NULL")
def bronze_suppliers():
    return (spark.table(SRC_SUPPLIERS)
        .select("supplier_id","supplier_name","contact_name","email","phone","country","lead_time_days")
        .withColumn("_ingested_at",  current_timestamp())
        .withColumn("_source_table", lit(SRC_SUPPLIERS)))
