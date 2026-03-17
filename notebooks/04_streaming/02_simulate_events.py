# Databricks notebook source

# COMMAND ----------

# MAGIC %run ../00_setup/_config

# COMMAND ----------

# MAGIC %md
# MAGIC # Simulate Streaming Events
# MAGIC
# MAGIC Generates a batch of new orders + order items and **appends** them to the
# MAGIC Bronze tables — simulating real-time events arriving from a source system.
# MAGIC
# MAGIC Run this notebook repeatedly to produce new data for the streaming pipeline to consume.

# COMMAND ----------

import random
import uuid
from datetime import datetime, timedelta
from pyspark.sql import Row
from pyspark.sql.functions import current_timestamp, lit

# How many new events to generate per run
N_NEW_ORDERS = dbutils.widgets.get("n_orders") if dbutils.widgets.getAll() else "50"
N_NEW_ORDERS = int(N_NEW_ORDERS)

BATCH_ID = str(uuid.uuid4())[:8]
print(f"Simulating {N_NEW_ORDERS} new orders  |  batch_id={BATCH_ID}")

# COMMAND ----------

# Pull existing dimension keys from Silver (already validated)
customer_ids = [r.customer_id for r in spark.table(T_SILVER_CUSTOMERS).select("customer_id").collect()]
product_ids  = [r.product_id  for r in spark.table(T_SILVER_PRODUCTS).select("product_id").collect()]
store_ids    = [r.store_id    for r in spark.table(T_SILVER_STORES).select("store_id").collect()]

print(f"Dimension pools — customers: {len(customer_ids)}, products: {len(product_ids)}, stores: {len(store_ids)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate New Orders

# COMMAND ----------

STATUSES       = ["completed", "shipped", "processing", "cancelled"]
PAYMENT_METHODS= ["credit_card", "debit_card", "paypal", "gift_card"]

def random_date_recent():
    days_ago = random.randint(0, 30)
    d = datetime.now() - timedelta(days=days_ago)
    return d.strftime("%Y-%m-%d")

new_orders = []
new_order_items = []

for _ in range(N_NEW_ORDERS):
    oid         = f"ORD-{uuid.uuid4().hex[:8].upper()}"
    cid         = random.choice(customer_ids)
    sid         = random.choice(store_ids)
    order_date  = random_date_recent()
    status      = random.choices(STATUSES, weights=[50,30,15,5])[0]
    payment     = random.choice(PAYMENT_METHODS)
    n_items     = random.randint(1, 5)

    items = []
    total = 0.0
    for _ in range(n_items):
        pid      = random.choice(product_ids)
        qty      = random.randint(1, 4)
        price    = round(random.uniform(5, 500), 2)
        discount = round(random.uniform(0, 0.3), 2)
        line_ttl = round(qty * price * (1 - discount), 2)
        total   += line_ttl
        items.append({
            "order_item_id": f"OI-{uuid.uuid4().hex[:8].upper()}",
            "order_id"     : oid,
            "product_id"   : pid,
            "quantity"     : str(qty),
            "unit_price"   : str(price),
            "discount"     : str(discount),
            "line_total"   : str(round(line_ttl, 2)),
        })

    new_orders.append({
        "order_id"        : oid,
        "customer_id"     : cid,
        "store_id"        : sid,
        "order_date"      : order_date,
        "status"          : status,
        "total_amount"    : str(round(total, 2)),
        "payment_method"  : payment,
        "shipping_address": f"{random.randint(1,999)} Main St, City, ST",
        "created_at"      : order_date,
    })
    new_order_items.extend(items)

print(f"Generated: {len(new_orders)} orders, {len(new_order_items)} order items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Append to Bronze Tables

# COMMAND ----------

from pyspark.sql import SparkSession

def append_to_bronze(rows_list, table_name):
    df = spark.createDataFrame([Row(**r) for r in rows_list])
    df = (df
        .withColumn("_ingested_at",   current_timestamp())
        .withColumn("_source_table",  lit(table_name))
        .withColumn("_batch_id",      lit(BATCH_ID)))
    df.write.format("delta").mode("append").saveAsTable(table_name)
    print(f"Appended {df.count():,} rows → {table_name}")

append_to_bronze(new_orders,      T_BRONZE_ORDERS)
append_to_bronze(new_order_items, T_BRONZE_ORDER_ITEMS)

# COMMAND ----------

# Verify new data landed
print("Bronze orders total:      ", spark.table(T_BRONZE_ORDERS).count())
print("Bronze order_items total: ", spark.table(T_BRONZE_ORDER_ITEMS).count())
print(f"\nNew batch_id: {BATCH_ID}")
display(spark.table(T_BRONZE_ORDERS).filter(f"_batch_id = '{BATCH_ID}'").limit(5))
