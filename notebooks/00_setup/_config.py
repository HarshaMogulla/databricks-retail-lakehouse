# Databricks notebook source

# COMMAND ----------
# MAGIC %md
# MAGIC # Shared Config
# MAGIC **%run this from every other notebook — do not run directly.**

# COMMAND ----------

# Source (landing) managed tables — generator writes here, bronze reads from here
T_SRC_CUSTOMERS   = "retail_bronze.src_customers"
T_SRC_PRODUCTS    = "retail_bronze.src_products"
T_SRC_STORES      = "retail_bronze.src_stores"
T_SRC_ORDERS      = "retail_bronze.src_orders"
T_SRC_ORDER_ITEMS = "retail_bronze.src_order_items"
T_SRC_INVENTORY   = "retail_bronze.src_inventory"
T_SRC_SUPPLIERS   = "retail_bronze.src_suppliers"

# Bronze managed Delta table names
T_BRONZE_CUSTOMERS   = "retail_bronze.customers"
T_BRONZE_PRODUCTS    = "retail_bronze.products"
T_BRONZE_STORES      = "retail_bronze.stores"
T_BRONZE_ORDERS      = "retail_bronze.orders"
T_BRONZE_ORDER_ITEMS = "retail_bronze.order_items"
T_BRONZE_INVENTORY   = "retail_bronze.inventory"
T_BRONZE_SUPPLIERS   = "retail_bronze.suppliers"

T_SILVER_CUSTOMERS        = "retail_silver.customers"
T_SILVER_PRODUCTS         = "retail_silver.products"
T_SILVER_STORES           = "retail_silver.stores"
T_SILVER_ORDERS           = "retail_silver.orders"
T_SILVER_ORDER_ITEMS      = "retail_silver.order_items"
T_SILVER_INVENTORY        = "retail_silver.inventory"
T_SILVER_ORDERS_QUARANTINE= "retail_silver.orders_quarantine"

T_GOLD_CUSTOMER_360        = "retail_gold.customer_360"
T_GOLD_DAILY_SALES_MART    = "retail_gold.daily_sales_mart"
T_GOLD_INVENTORY_KPI       = "retail_gold.inventory_kpi"
T_GOLD_PRODUCT_PERFORMANCE = "retail_gold.product_performance"
T_GOLD_REALTIME            = "retail_gold.realtime_dashboard"

print("Config loaded.")
