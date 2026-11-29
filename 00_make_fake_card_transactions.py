# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Step 0: make fake card transactions
# MAGIC
# MAGIC Everything here is made up. No real cardholders, accounts or merchants.
# MAGIC Each record is one card transaction: a charge, or a refund that points back to the charge
# MAGIC it reverses (`parent_transaction_id`) and carries that charge's amount (`original_amount`).
# MAGIC
# MAGIC Five problems are planted in every batch so the pipeline and DQX have something to catch:
# MAGIC 1. a charge with no account
# MAGIC 2. a refund whose original amount came through negative (the sign got flipped)
# MAGIC 3. a $4,000.00 refund against a $40.00 charge (one system sent cents, the other dollars)
# MAGIC 4. a transaction dated 2062 (the digits of 2026 swapped)
# MAGIC 5. the same transaction twice (identical rows, like a file that got replayed)
# MAGIC
# MAGIC Run it once with `batch = 1`, run the pipeline, then run it again with `batch = 2`
# MAGIC to show the pipeline picking up only the new file.
# MAGIC
# MAGIC `clean_rows` sets how many normal transactions each batch gets. The counts in the video
# MAGIC assume the defaults (2,000 for batch 1, half that for batch 2). Raise it if you want
# MAGIC something heavier to practice Spark on; it is generated on the driver, so stay under a
# MAGIC few hundred thousand rows.

# COMMAND ----------

# The environment is added to each catalog name: bronze_dev, silver_dev, gold_dev
dbutils.widgets.text("environment", "dev")
dbutils.widgets.text("bronze_catalog", "bronze")
dbutils.widgets.text("silver_catalog", "silver")
dbutils.widgets.text("gold_catalog", "gold")
dbutils.widgets.text("schema", "card_demo")
dbutils.widgets.text("batch", "1")
dbutils.widgets.text("clean_rows", "2000")

environment = dbutils.widgets.get("environment")
bronze_catalog = dbutils.widgets.get("bronze_catalog")
silver_catalog = dbutils.widgets.get("silver_catalog")
gold_catalog = dbutils.widgets.get("gold_catalog")
schema = dbutils.widgets.get("schema")
batch = int(dbutils.widgets.get("batch"))
clean_rows = int(dbutils.widgets.get("clean_rows"))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {bronze_catalog}_{environment}.{schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_catalog}_{environment}.{schema}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold_catalog}_{environment}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {bronze_catalog}_{environment}.{schema}.raw")
landing = f"/Volumes/{bronze_catalog}_{environment}/{schema}/raw/card_transactions"
print("Landing files in:", landing)

# COMMAND ----------

# --- generator start (plain Python, no Spark, so it can be checked anywhere) ---
import calendar
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

# merchant_id, name, mcc, category, (low, high) charge amount in dollars, refunds allowed
MERCHANTS = [
    ("MER-1001", "Corner Market",       "5411", "Grocery",            (6, 140),    True),
    ("MER-1002", "Harbor Coffee Co.",   "5814", "Quick service food", (3, 28),     True),
    ("MER-1003", "Summit Outfitters",   "5941", "Sporting goods",     (15, 420),   True),
    ("MER-1004", "Bluebird Books",      "5942", "Books",              (8, 75),     True),
    ("MER-1005", "Northside Fuel",      "5541", "Fuel",               (20, 95),    False),
    ("MER-1006", "Pixel Streaming",     "4899", "Streaming",          (8, 23),     True),
    ("MER-1007", "Riverbend Hardware",  "5251", "Hardware",           (5, 380),    True),
    ("MER-1008", "Copper Pot Bistro",   "5812", "Restaurants",        (18, 210),   True),
    ("MER-1009", "Metro Transit Pass",  "4111", "Transit",            (3, 120),    False),
    ("MER-1010", "Lumen Electronics",   "5732", "Electronics",        (12, 1600),  True),
    ("MER-1011", "Velvet Petals",       "5992", "Florists",           (25, 160),   True),
    ("MER-1012", "Atlas Airways",       "4511", "Airlines",           (89, 1250),  True),
]
# opens Apr 1, 2026 (it also shows up as a new merchant in the scd2 example)
NEW_MERCHANT = ("MER-1013", "Fern and Folly Garden", "5261", "Garden supply", (9, 240), True)

# the same changes the scd2 example lands as merchant history
RENAME_AT = datetime(2026, 4, 10, 9, 0, tzinfo=timezone.utc)      # Corner Market adds a deli
RECATEGORY_AT = datetime(2026, 4, 15, 9, 0, tzinfo=timezone.utc)  # Summit moves to apparel
CLOSED_AT = datetime(2026, 5, 1, 0, 0, tzinfo=timezone.utc)       # Velvet Petals closes Apr 30
NEW_MERCHANT_AT = datetime(2026, 4, 1, 0, 0, tzinfo=timezone.utc)

MONTHS = {1: [(2026, m) for m in range(1, 7)],   # batch 1: Jan to Jun 2026
          2: [(2026, m) for m in range(7, 10)]}  # batch 2: Jul to Sep 2026


def money(x):
    return Decimal(str(round(x, 2)))


def iso(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def merchant_as_of(m, ts):
    """Name, mcc and category the way the card network would have sent them at time ts."""
    merchant_id, name, mcc, category = m[0], m[1], m[2], m[3]
    if merchant_id == "MER-1001" and ts >= RENAME_AT:
        name = "Corner Market and Deli"
    if merchant_id == "MER-1003" and ts >= RECATEGORY_AT:
        mcc, category = "5699", "Apparel"
    return name, mcc, category


def make_transactions(batch, clean_rows=2000):
    rng = random.Random(42 + batch)
    n_clean = clean_rows if batch == 1 else clean_rows // 2
    n_refunds = round(n_clean * 0.04)
    n_charges = n_clean - n_refunds
    months = MONTHS[batch]
    first_day = datetime(months[0][0], months[0][1], 1, tzinfo=timezone.utc)
    last_y, last_m = months[-1]
    end = datetime(last_y, last_m, calendar.monthrange(last_y, last_m)[1], 23, 59, 59,
                   tzinfo=timezone.utc)
    span = int((end - first_day).total_seconds())
    accounts = [f"ACCT-{i:04d}" for i in range(1, 401)]
    seq = iter(range(1, 10_000_000))

    def next_id():
        return f"TXN-{batch}{next(seq):07d}"

    def open_merchants(ts):
        ms = [m for m in MERCHANTS if not (m[0] == "MER-1011" and ts >= CLOSED_AT)]
        if ts >= NEW_MERCHANT_AT:
            ms.append(NEW_MERCHANT)
        return ms

    def charge_row(m, ts, amount, account):
        name, mcc, category = merchant_as_of(m, ts)
        return {
            "transaction_id": next_id(), "parent_transaction_id": None,
            "account_id": account, "merchant_id": m[0], "merchant_name": name,
            "mcc": mcc, "merchant_category": category, "transaction_type": "charge",
            "amount": amount, "original_amount": None, "currency": "USD",
            "transaction_at": iso(ts),
        }

    def refund_row(charge, amount, original_amount, ts):
        row = dict(charge)
        row.update({
            "transaction_id": next_id(), "parent_transaction_id": charge["transaction_id"],
            "transaction_type": "refund", "amount": amount,
            "original_amount": original_amount, "transaction_at": iso(ts),
        })
        return row

    # clean charges, spread over the batch's months, in time order
    times = sorted(first_day + timedelta(seconds=rng.randrange(span)) for _ in range(n_charges))
    charges = []
    for ts in times:
        m = rng.choice(open_merchants(ts))
        low, high = m[4]
        amount = money(low * (high / low) ** rng.random())  # most small, a few big
        charges.append(charge_row(m, ts, amount, rng.choice(accounts)))

    # two late charges at Velvet Petals after it closed (a terminal nobody switched off)
    if batch == 1:
        velvet = next(m for m in MERCHANTS if m[0] == "MER-1011")
        for day in (9, 23):
            charges[-day] = charge_row(velvet, datetime(2026, 6, day, 15, 5, tzinfo=timezone.utc),
                                       money(48.5 + day), rng.choice(accounts))

    # the two charges the planted refunds point back to: the first ones in the batch's
    # last month, so they come before the planted refunds on the 14th
    def last_month_charge(merchant_id, skip=()):
        for c in charges:
            if (c["merchant_id"] == merchant_id and c["transaction_at"].startswith(f"{last_y}-{last_m:02d}")
                    and c["transaction_id"] not in skip):
                return c
        raise ValueError(f"no charge for {merchant_id} in the last month")

    hook_parent = last_month_charge("MER-1010")
    hook_parent["amount"] = Decimal("40.00")
    flipped_parent = last_month_charge("MER-1007")
    flipped_parent["amount"] = Decimal("120.00")
    reserved = {hook_parent["transaction_id"], flipped_parent["transaction_id"]}

    # clean refunds: full or partial, a few days after the charge, never past the batch end
    refundable = [c for c in charges if c["transaction_id"] not in reserved
                  and next(m for m in MERCHANTS + [NEW_MERCHANT] if m[0] == c["merchant_id"])[5]]
    refunds = []
    for c in rng.sample(refundable, n_refunds):
        charged = datetime.strptime(c["transaction_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        ts = min(charged + timedelta(days=rng.randint(1, 20), seconds=rng.randrange(86400)), end)
        amount = c["amount"] if rng.random() < 0.7 else money(float(c["amount"]) * rng.uniform(0.2, 0.8))
        refunds.append(refund_row(c, amount, c["amount"], ts))

    rows = sorted(charges + refunds, key=lambda r: r["transaction_at"])
    assert len(rows) == n_clean

    # --- plant the problems ---
    planted_day = datetime(last_y, last_m, 14, 10, 31, tzinfo=timezone.utc)
    bistro = next(m for m in MERCHANTS if m[0] == "MER-1008")
    books = next(m for m in MERCHANTS if m[0] == "MER-1004")

    # 1. no account
    no_account = charge_row(bistro, planted_day, Decimal("86.40"), None)
    # 2. original amount recorded negative: breaks original_not_negative and refund_within_original
    flipped = refund_row(flipped_parent, Decimal("12.00"), Decimal("-120.00"),
                         planted_day + timedelta(hours=2))
    # 3. the $4,000.00 refund against the $40.00 charge
    hook = refund_row(hook_parent, Decimal("4000.00"), Decimal("40.00"),
                      planted_day + timedelta(hours=5))
    # 4. a date in the future: 2026 with two digits swapped
    future = charge_row(books, planted_day, Decimal("18.99"), rng.choice(accounts))
    future["transaction_at"] = future["transaction_at"].replace(str(last_y), "2062", 1)
    rows += [no_account, flipped, hook, future]
    # 5. the same transaction twice, identical values
    rows.append(dict(rows[0]))
    return rows
# --- generator end ---

# COMMAND ----------

rows = make_transactions(batch, clean_rows)

df = spark.createDataFrame(rows, schema="""
    transaction_id STRING, parent_transaction_id STRING, account_id STRING,
    merchant_id STRING, merchant_name STRING, mcc STRING, merchant_category STRING,
    transaction_type STRING, amount DECIMAL(12,2), original_amount DECIMAL(12,2),
    currency STRING, transaction_at STRING
""")

(df.coalesce(1)
   .write.mode("append")
   .json(f"{landing}/batch_{batch}"))

print(f"Wrote {df.count()} rows to {landing}/batch_{batch}")
display(df.where("transaction_type = 'refund'").orderBy(df.amount.desc()).limit(10))