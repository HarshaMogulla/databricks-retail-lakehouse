# Databricks notebook source

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------
# MAGIC %md
# MAGIC # 01 — Synthetic Data Generator
# MAGIC
# MAGIC Generates realistic retail data across seven entities for the full medallion pipeline.
# MAGIC
# MAGIC | Entity | Volume |
# MAGIC |--------|--------|
# MAGIC | customers | ~1,020 (with dupes) |
# MAGIC | products | 300 |
# MAGIC | stores | 15 |
# MAGIC | suppliers | 50 |
# MAGIC | orders | 15,000 |
# MAGIC | order_items | ~40,000 |
# MAGIC | inventory | 4,500 |

# COMMAND ----------

import random, uuid
from datetime import datetime, timedelta
import pandas as pd

random.seed(42)

def random_date(start, end):
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))

START_DATE = datetime(2022, 1, 1)
END_DATE   = datetime(2024, 12, 31)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Customers

# COMMAND ----------

SEGMENTS    = ["Bronze", "Silver", "Gold", "Platinum"]
SEG_WEIGHTS = [0.4, 0.3, 0.2, 0.1]

first_names = [
    "James","Mary","John","Patricia","Robert","Jennifer","Michael","Linda",
    "David","Elizabeth","William","Barbara","Richard","Susan","Joseph","Jessica",
    "Thomas","Sarah","Charles","Karen","Daniel","Lisa","Matthew","Nancy",
    "Anthony","Betty","Mark","Margaret","Donald","Sandra","Steven","Ashley",
    "Andrew","Dorothy","Paul","Kimberly","Joshua","Emily","Kenneth","Donna",
]
last_names = [
    "Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis",
    "Rodriguez","Martinez","Hernandez","Lopez","Gonzalez","Wilson","Anderson",
    "Thomas","Taylor","Moore","Jackson","Martin","Lee","Perez","Thompson","White",
    "Harris","Sanchez","Clark","Ramirez","Lewis","Robinson","Walker","Young",
]
states = ["CA","TX","NY","FL","IL","PA","OH","GA","NC","MI","NJ","VA","WA","AZ","MA"]
cities = [
    "Portland","Austin","Denver","Phoenix","Seattle","Chicago","Boston","Miami",
    "Nashville","Charlotte","Dallas","Atlanta","Orlando","Detroit","Minneapolis",
]
domains = ["gmail.com","yahoo.com","outlook.com","hotmail.com","icloud.com"]

customers = []
for _ in range(1000):
    fn = random.choice(first_names)
    ln = random.choice(last_names)
    customers.append({
        "customer_id"  : str(uuid.uuid4()),
        "first_name"   : fn,
        "last_name"    : ln,
        "email"        : f"{fn.lower()}.{ln.lower()}{random.randint(1,999)}@{random.choice(domains)}",
        "phone"        : f"({random.randint(200,999)}) {random.randint(200,999)}-{random.randint(1000,9999)}",
        "address"      : f"{random.randint(100,9999)} {random.choice(['Main','Oak','Elm','Pine','Cedar','Maple','Walnut','Birch'])} St",
        "city"         : random.choice(cities),
        "state"        : random.choice(states),
        "zip_code"     : str(random.randint(10000, 99999)),
        "country"      : "USA",
        "gender"       : random.choice(["Male", "Female", None]),
        "date_of_birth": f"{random.randint(1950,2005)}-{random.randint(1,12):02d}-{random.randint(1,28):02d}",
        "segment"      : random.choices(SEGMENTS, weights=SEG_WEIGHTS)[0],
        "created_at"   : random_date(START_DATE, END_DATE).isoformat(),
        "is_active"    : str(random.choice([True, True, True, True, False])),
    })

CUSTOMER_IDS = [c["customer_id"] for c in customers]
df_customers = pd.DataFrame(customers)

# Inject ~2% duplicates to demo dedup in Silver
dupes = df_customers.sample(frac=0.02, random_state=1)
df_customers = pd.concat([df_customers, dupes], ignore_index=True)
print(f"Customers (with dupes): {len(df_customers)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Products

# COMMAND ----------

CATEGORIES = {
    "Electronics"     : ["Laptops", "Phones", "Tablets", "Headphones", "Cameras"],
    "Clothing"        : ["Mens Tops", "Womens Tops", "Footwear", "Outerwear", "Sportswear"],
    "Home and Kitchen": ["Cookware", "Furniture", "Bedding", "Appliances", "Decor"],
    "Books"           : ["Fiction", "Non-Fiction", "Science", "History", "Children"],
    "Sports"          : ["Gym Equipment", "Outdoor", "Cycling", "Swimming", "Team Sports"],
}

SUPPLIER_IDS = [str(uuid.uuid4()) for _ in range(50)]

adjectives = ["Premium","Classic","Pro","Ultra","Essential","Smart","Deluxe","Eco","Compact","Elite"]
brands     = ["Zenith","Apex","Nova","Vertex","Pulse","Core","Drift","Edge","Summit","Horizon"]

products = []
for _ in range(300):
    category    = random.choice(list(CATEGORIES.keys()))
    subcategory = random.choice(CATEGORIES[category])
    cost  = round(random.uniform(5, 800), 2)
    price = round(cost * random.uniform(1.2, 2.5), 2)
    products.append({
        "product_id"  : str(uuid.uuid4()),
        "product_name": f"{random.choice(adjectives)} {subcategory} {random.randint(100,999)}",
        "category"    : category,
        "subcategory" : subcategory,
        "brand"       : random.choice(brands),
        "sku"         : f"SKU-{random.randint(10000000,99999999)}",
        "cost"        : str(cost),
        "price"       : str(price),
        "weight_kg"   : str(round(random.uniform(0.1, 25.0), 2)),
        "supplier_id" : random.choice(SUPPLIER_IDS),
        "is_active"   : str(random.choice([True, True, True, False])),
        "created_at"  : random_date(START_DATE, datetime(2023, 6, 1)).isoformat(),
    })

PRODUCT_IDS = [p["product_id"] for p in products]
df_products = pd.DataFrame(products)
print(f"Products: {len(df_products)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Suppliers

# COMMAND ----------

supplier_names = [
    "Pacific Trade Co","Atlas Supply Group","Summit Distribution","Meridian Wholesale",
    "Pinnacle Imports","Horizon Logistics","Sterling Partners","Nordic Freight",
    "Continental Goods","Cascade Sourcing","Vanguard Trading","Pioneer Exports",
    "Liberty Supply","Falcon Distribution","Anchor Wholesale","Delta Logistics",
    "Emerald Trading","Granite Sourcing","Ironwood Imports","Keystone Partners",
]

suppliers = []
for i, sid in enumerate(SUPPLIER_IDS):
    name = supplier_names[i % len(supplier_names)] if i < len(supplier_names) else f"Supplier {i+1} LLC"
    suppliers.append({
        "supplier_id"    : sid,
        "supplier_name"  : name,
        "contact_name"   : f"{random.choice(['Alex','Sam','Jordan','Taylor','Morgan','Casey'])} {random.choice(['Chen','Patel','Kim','Singh','Nakamura','Santos'])}",
        "email"          : f"contact@{name.lower().replace(' ','')[:12]}.com",
        "phone"          : f"+1-{random.randint(200,999)}-{random.randint(200,999)}-{random.randint(1000,9999)}",
        "country"        : random.choice(["USA", "China", "Germany", "India", "Brazil", "Canada"]),
        "lead_time_days" : str(random.randint(3, 45)),
        "created_at"     : random_date(START_DATE, END_DATE).isoformat(),
    })
df_suppliers = pd.DataFrame(suppliers)
print(f"Suppliers: {len(df_suppliers)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Stores

# COMMAND ----------

store_defs = [
    ("Downtown Flagship", "New York",    "NY", "Physical"),
    ("Westside Mall",     "Los Angeles", "CA", "Physical"),
    ("Lakefront Store",   "Chicago",     "IL", "Physical"),
    ("Harbor Point",      "Houston",     "TX", "Physical"),
    ("Midtown Hub",       "Atlanta",     "GA", "Physical"),
    ("Riverside Plaza",   "Portland",    "OR", "Physical"),
    ("Tech Park Store",   "San Jose",    "CA", "Physical"),
    ("Suburban Square",   "Phoenix",     "AZ", "Physical"),
    ("University Center", "Boston",      "MA", "Physical"),
    ("Airport Terminal",  "Denver",      "CO", "Physical"),
    ("Online Store US",   "Seattle",     "WA", "Online"),
    ("Online Store East", "New York",    "NY", "Online"),
    ("Holiday Pop-Up",    "Miami",       "FL", "Pop-Up"),
    ("Festival Pop-Up",   "Austin",      "TX", "Pop-Up"),
    ("Outlet Center",     "Nashville",   "TN", "Physical"),
]

STORE_IDS = [str(uuid.uuid4()) for _ in range(15)]
stores = []
for i, sid in enumerate(STORE_IDS):
    name, city, state, stype = store_defs[i]
    stores.append({
        "store_id"   : sid,
        "store_name" : name,
        "city"       : city,
        "state"      : state,
        "country"    : "USA",
        "store_type" : stype,
        "opened_date": random_date(datetime(2015, 1, 1), datetime(2022, 12, 31)).date().isoformat(),
        "sqft"       : str(random.randint(1000, 50000)),
        "manager"    : f"{random.choice(['Emily','Marcus','Priya','Carlos','Yuki','David'])} {random.choice(['Torres','Nguyen','Johansson','Okafor','Rivera','Shah'])}",
    })
df_stores = pd.DataFrame(stores)
print(f"Stores: {len(df_stores)}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Orders & Order Items

# COMMAND ----------

ORDER_IDS   = [str(uuid.uuid4()) for _ in range(15000)]
STATUSES    = ["completed", "completed", "completed", "shipped", "processing", "cancelled", "returned"]
PAYMENT_MET = ["credit_card", "debit_card", "paypal", "apple_pay", "gift_card"]

orders, order_items = [], []
for oid in ORDER_IDS:
    cid        = random.choice(CUSTOMER_IDS)
    sid        = random.choice(STORE_IDS)
    order_date = random_date(START_DATE, END_DATE)
    n_items    = random.randint(1, 6)
    chosen     = random.sample(PRODUCT_IDS, n_items)
    total      = 0.0
    for prow in df_products[df_products["product_id"].isin(chosen)].itertuples():
        qty        = random.randint(1, 4)
        unit_price = float(prow.price)
        discount   = round(random.uniform(0, 0.15), 2)
        line_total = round(unit_price * qty * (1 - discount), 2)
        total     += line_total
        order_items.append({
            "order_item_id": str(uuid.uuid4()),
            "order_id"     : oid,
            "product_id"   : prow.product_id,
            "quantity"     : str(qty),
            "unit_price"   : str(unit_price),
            "discount"     : str(discount),
            "line_total"   : str(line_total),
        })
    city  = random.choice(["New York","Los Angeles","Chicago","Houston","Phoenix","Seattle"])
    state = random.choice(["NY","CA","IL","TX","AZ","WA"])
    orders.append({
        "order_id"        : oid,
        "customer_id"     : cid,
        "store_id"        : sid,
        "order_date"      : order_date.isoformat(),
        "status"          : random.choice(STATUSES),
        "total_amount"    : str(round(total, 2)),
        "payment_method"  : random.choice(PAYMENT_MET),
        "shipping_address": f"{random.randint(100,9999)} {random.choice(['Main','Oak','Elm','Pine','Maple'])} St, {city}, {state}",
        "created_at"      : order_date.isoformat(),
    })

df_orders      = pd.DataFrame(orders)
df_order_items = pd.DataFrame(order_items)
print(f"Orders: {len(df_orders):,}  |  Order items: {len(df_order_items):,}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Inventory Snapshots

# COMMAND ----------

inventory = []
snap_date = datetime(2024, 12, 1)
for pid in PRODUCT_IDS:
    for sid in STORE_IDS:
        qty           = random.randint(0, 500)
        reorder_level = random.randint(10, 50)
        inventory.append({
            "inventory_id" : str(uuid.uuid4()),
            "product_id"   : pid,
            "store_id"     : sid,
            "qty_on_hand"  : str(qty),
            "reorder_level": str(reorder_level),
            "below_reorder": str(qty < reorder_level),
            "snapshot_date": snap_date.date().isoformat(),
            "last_updated" : snap_date.isoformat(),
        })
df_inventory = pd.DataFrame(inventory)
print(f"Inventory: {len(df_inventory):,}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Write to Managed Delta Tables

# COMMAND ----------

def write_src_table(pandas_df, table_name):
    sdf = spark.createDataFrame(pandas_df.astype(str).where(pandas_df.notna(), other=None))
    sdf.write.format("delta").mode("overwrite").saveAsTable(table_name)
    print(f"  {table_name:<40} {sdf.count():>10,} rows")

print("Writing source tables ...")
write_src_table(df_suppliers,   T_SRC_SUPPLIERS)
write_src_table(df_products,    T_SRC_PRODUCTS)
write_src_table(df_stores,      T_SRC_STORES)
write_src_table(df_customers,   T_SRC_CUSTOMERS)
write_src_table(df_orders,      T_SRC_ORDERS)
write_src_table(df_order_items, T_SRC_ORDER_ITEMS)
write_src_table(df_inventory,   T_SRC_INVENTORY)
print("\nAll source tables written.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Verify

# COMMAND ----------

src_tables = [T_SRC_SUPPLIERS, T_SRC_PRODUCTS, T_SRC_STORES, T_SRC_CUSTOMERS,
              T_SRC_ORDERS, T_SRC_ORDER_ITEMS, T_SRC_INVENTORY]

print(f"{'Table':<45} {'Rows':>10}")
print("-" * 57)
for t in src_tables:
    rows = spark.table(t).count()
    print(f"{t:<45} {rows:>10,}")
