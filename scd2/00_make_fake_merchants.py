# Databricks notebook source
# MAGIC %md
# MAGIC # Step 0: make fake merchant records that change over time
# MAGIC
# MAGIC Everything here is made up. No real merchants or phone numbers.
# MAGIC Each record is one merchant as a card processor's merchant feed would describe it,
# MAGIC with its `last_updated` time. The merchant ids match the card transactions in the
# MAGIC main demo, so the two can be joined.
# MAGIC
# MAGIC - `batch = 1`: the first full load, 12 merchants, all last updated Dec 1, 2025.
# MAGIC - `batch = 2`: only what changed since then (like pulling the feed with a "changed since" filter):
# MAGIC   1. Corner Market is renamed Corner Market and Deli
# MAGIC   2. Summit Outfitters changes category code (MCC 5941 Sporting goods to 5699 Apparel)
# MAGIC   3. Velvet Petals closes
# MAGIC   4. Harbor Coffee Co. gets a new phone number (a change we do NOT keep history for)
# MAGIC   5. a new merchant, Fern and Folly Garden, opens
# MAGIC
# MAGIC Run batch 1, run the pipeline, then run batch 2 and run the pipeline again.

# COMMAND ----------

# The environment is added to each catalog name: bronze_dev, silver_dev, gold_dev
dbutils.widgets.text("environment", "dev")
dbutils.widgets.text("bronze_catalog", "bronze")
dbutils.widgets.text("schema", "card_demo")
dbutils.widgets.text("batch", "1")

environment = dbutils.widgets.get("environment")
bronze_catalog = dbutils.widgets.get("bronze_catalog")
schema = dbutils.widgets.get("schema")
batch = int(dbutils.widgets.get("batch"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {bronze_catalog}_{environment}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {bronze_catalog}_{environment}.{schema}.raw")
landing = f"/Volumes/{bronze_catalog}_{environment}/{schema}/raw/merchants"
print("Landing files in:", landing)

# COMMAND ----------

# --- generator start (plain Python, no Spark) ---
# merchant_id, name, mcc, category, city, opening_date
MERCHANTS = [
    ("MER-1001", "Corner Market",      "5411", "Grocery",            "Springfield", "2014-03-01"),
    ("MER-1002", "Harbor Coffee Co.",  "5814", "Quick service food", "Bayport",     "2019-06-01"),
    ("MER-1003", "Summit Outfitters",  "5941", "Sporting goods",     "Ridgeview",   "2011-09-01"),
    ("MER-1004", "Bluebird Books",     "5942", "Books",              "Springfield", "2008-04-01"),
    ("MER-1005", "Northside Fuel",     "5541", "Fuel",               "Ridgeview",   "2016-01-01"),
    ("MER-1006", "Pixel Streaming",    "4899", "Streaming",          "Online",      "2020-02-01"),
    ("MER-1007", "Riverbend Hardware", "5251", "Hardware",           "Bayport",     "2009-07-01"),
    ("MER-1008", "Copper Pot Bistro",  "5812", "Restaurants",        "Springfield", "2018-05-01"),
    ("MER-1009", "Metro Transit Pass", "4111", "Transit",            "Springfield", "2012-01-01"),
    ("MER-1010", "Lumen Electronics",  "5732", "Electronics",        "Ridgeview",   "2015-08-01"),
    ("MER-1011", "Velvet Petals",      "5992", "Florists",           "Bayport",     "2017-02-01"),
    ("MER-1012", "Atlas Airways",      "4511", "Airlines",           "Online",      "2010-10-01"),
]


def merchant(i, m):
    merchant_id, name, mcc, category, city, opened = m
    return {
        "merchant_id": merchant_id,
        "merchant_name": name,
        "mcc": mcc,
        "merchant_category": category,
        "city": city,
        "opening_date": opened,
        "closed_date": None,
        "phone_number": f"+1 555 01{i:02d}",
        "last_updated": "2025-12-01T08:00:00Z",
    }


def make_merchants(batch):
    first_load = [merchant(i, m) for i, m in enumerate(MERCHANTS, start=1)]
    if batch == 1:
        return first_load

    by_id = {r["merchant_id"]: r for r in first_load}

    def changed(merchant_id, last_updated, **new_values):
        row = dict(by_id[merchant_id])
        row.update(new_values)
        row["last_updated"] = last_updated
        return row

    return [
        # 1. renamed
        changed("MER-1001", "2026-04-10T09:00:00Z", merchant_name="Corner Market and Deli"),
        # 2. new category code
        changed("MER-1003", "2026-04-15T09:00:00Z", mcc="5699", merchant_category="Apparel"),
        # 3. closed
        changed("MER-1011", "2026-04-30T17:00:00Z", closed_date="2026-04-30"),
        # 4. phone number only: updated in place, no new history row
        changed("MER-1002", "2026-04-20T09:00:00Z", phone_number="+1 555 0199"),
        # 5. brand new merchant
        {
            "merchant_id": "MER-1013",
            "merchant_name": "Fern and Folly Garden",
            "mcc": "5261",
            "merchant_category": "Garden supply",
            "city": "Ridgeview",
            "opening_date": "2026-04-01",
            "closed_date": None,
            "phone_number": "+1 555 0113",
            "last_updated": "2026-04-01T08:00:00Z",
        },
    ]
# --- generator end ---

# COMMAND ----------

rows = make_merchants(batch)

df = spark.createDataFrame(rows, schema="""
    merchant_id STRING, merchant_name STRING, mcc STRING, merchant_category STRING,
    city STRING, opening_date STRING, closed_date STRING, phone_number STRING,
    last_updated STRING
""")

(df.coalesce(1)
   .write.mode("append")
   .json(f"{landing}/batch_{batch}"))

print(f"Wrote {df.count()} rows to {landing}/batch_{batch}")
display(df)
