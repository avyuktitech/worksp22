# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "02e432b4-ad68-4046-86b8-29e1850a8396",
# META       "default_lakehouse_name": "ajaylakehouse2314",
# META       "default_lakehouse_workspace_id": "a33981ec-faeb-4089-9386-d4618c761c45",
# META       "known_lakehouses": [
# META         {
# META           "id": "02e432b4-ad68-4046-86b8-29e1850a8396"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Day 4 Notebook 2: Advanced PySpark with digital payments
# 
# **Course:** Microsoft Fabric DP-700, Module 4. This notebook repeats the seven demo topics at an advanced level.
# 
# **Scenario:** a payment company receives nested JSON transactions. One merchant is far busier than the rest, some payments are sent twice, some arrive late, and merchant details change over time. All names, rates and fees are sample values.
# 
# | Part | Topic | Advanced techniques |
# |---|---|---|
# | 1 | Spark session | Adaptive query execution, reading a query plan |
# | 2 | DataFrames | Explicit nested schema, corrupt records, higher-order functions |
# | 3 | Cleansing | Rule engine that records every failed rule |
# | 4 | Joins and aggregations | Effective-date join, skew and salting, rollup, pivot, sessions |
# | 5 | Duplicates, missing, late | Near-duplicates, gap filling, interpolation, watermark loads |
# | 6 | Delta | MERGE, SCD Type 2, replaceWhere, change data feed, constraints, OPTIMIZE |
# | 7 | Schema evolution | Schema drift detector with accept, warn and block |
# | 8 | Challenge queries | Five questions with solutions |
# 
# **Before you start:** attach `LH_Day4` as the default lakehouse and run the cells from top to bottom. All tables start with `a2_`, so Notebook 1 tables are not affected.
# 
# **About the expected results:** they come from a test run on open-source Spark 3.5. Delta writes and MERGE were simulated there. Cells marked **Fabric only** were not run, so try them in your workspace before class.


# MARKDOWN ********************

# ## Part 1: Spark session and query plans

# MARKDOWN ********************

# ### 1.1 Reset and check the session
# Deletes only the `a2_` training tables, so the notebook can be run again. Do not use DROP lines like this in production.

# CELL ********************

# PURPOSE: Import the libraries, delete old training tables and show the main Spark settings.

# F = column functions, T = data types, Window = calculations across related rows
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Training reset only: delete the a2_ tables from an earlier run
for t in ["a2_payments", "a2_quarantine", "a2_control", "a2_gold_daily", "a2_dim_merchant"]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")

# SET returns the current value of each setting
for key in ["spark.sql.adaptive.enabled", "spark.sql.adaptive.skewJoin.enabled",
            "spark.sql.autoBroadcastJoinThreshold", "spark.sql.shuffle.partitions"]:
    print(f"{key:45} {spark.sql(f'SET {key}').first()['value']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 1.2 Create the source files
# Creates 2,000 payments by formula, so everyone gets the same numbers. Problems are added on purpose: repeated lines, payments sent twice, bad values and one broken JSON line.

# CELL ********************

# PURPOSE: Create the first JSON file by formula, with problems added on purpose.

import json
from datetime import datetime, timedelta

# First timestamp and the price of each product
BASE = datetime(2026, 12, 1)
PRICES = {"SKU1": 250.0, "SKU2": 480.0, "SKU3": 1200.0, "SKU4": 90.0, "SKU5": 3500.0}

# Build one payment. txn_id, shift_min and received let us create repeats and late rows
def payment(i, txn_id=None, shift_min=0, received=None):
    ts = BASE + timedelta(minutes=3.5 * i + shift_min)
    # Each payment has 1 to 3 items
    items = [{"sku": f"SKU{1 + (i + j) % 5}", "qty": 1 + (i + j) % 3, "price": PRICES[f"SKU{1 + (i + j) % 5}"]}
             for j in range(1 + i % 3)]
    # Correct amount = sum of quantity x price
    total = sum(x["qty"] * x["price"] for x in items)
    return {"txn_id": txn_id or f"P{i:05d}",
            "event_time": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "received_at": (received or ts + timedelta(seconds=3)).strftime("%Y-%m-%d %H:%M:%S"),
            "customer": {"id": f"C{1 + (i * 7 + i // 11) % 40:02d}", "phone": f"+91-98{i % 1000:03d} {i % 97:05d}"},
            "merchant_id": "M1" if i % 10 < 6 else f"M{2 + i % 7}",      # M1 gets 60% of the traffic
            "amount": f"{total:,.2f}",                                   # text with a comma: 1,250.00
            "currency": "USD" if i % 9 == 0 else "INR",
            "status": ["SUCCESS", "success ", "FAILED", "SUCCESS", "Success"][i % 5],
            "items": items}

# lines = rows in file 1, late = payments kept for file 2
lines, late = [], []
# Create 2,000 payments and damage some of them
for i in range(1, 2001):
    p = payment(i)
    if i % 150 == 0: p["customer"]["id"] = None          # missing customer
    if i % 170 == 0: p["amount"] = "N/A"                 # bad amount
    if i % 190 == 0: p["amount"] = "1.00"                # amount does not match the items
    if i % 130 == 5 and i < 900:
        late.append(i); continue                         # held back, arrives in file 2
    lines.append(json.dumps(p))
    if i % 80 == 0: lines.append(json.dumps(p))          # same line repeated
    if i % 100 == 1: lines.append(json.dumps(payment(i, txn_id=f"P{i:05d}R", shift_min=2)))   # paid twice
lines.append('{"txn_id": "P99999", "event_time": "2026-12-05 ')                               # broken JSON

# Write one JSON object per line
notebookutils.fs.put("Files/day4_adv/payments/file1.json", "\n".join(lines), True)
print("Lines in file 1:", len(lines), "| held back for file 2:", len(late))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Lines in file 1: 2039 | held back for file 2: 7
# ```

# MARKDOWN ********************

# **Teaching point:** `spark.sql.adaptive.enabled` lets Spark change the plan while the query runs. It can merge small shuffle partitions, switch to a broadcast join and split skewed partitions.

# MARKDOWN ********************

# ## Part 2: Advanced DataFrames

# MARKDOWN ********************

# ### 2.1 Read nested JSON with an explicit schema
# An explicit schema is faster than inference and protects the types. Broken lines go to `_corrupt_record` instead of stopping the load.

# CELL ********************

# PURPOSE: Read nested JSON with fixed types and catch broken lines.

# Structure of one item inside the items array
item = T.StructType([T.StructField("sku", T.StringType()), T.StructField("qty", T.IntegerType()),
                     T.StructField("price", T.DoubleType())])
# Structure of the full payment. customer is a struct, items is an array
schema = T.StructType([
    T.StructField("txn_id", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("received_at", T.StringType()),
    T.StructField("customer", T.StructType([T.StructField("id", T.StringType()),
                                            T.StructField("phone", T.StringType())])),
    T.StructField("merchant_id", T.StringType()),
    T.StructField("amount", T.StringType()),
    T.StructField("currency", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("items", T.ArrayType(item)),
    T.StructField("_corrupt_record", T.StringType())])

# PERMISSIVE keeps broken lines and puts their text in _corrupt_record
def read_payments(path):
    return (spark.read.schema(schema).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record").json(path))

# cache() keeps the data in memory, because the next cells use it many times
raw = read_payments("Files/day4_adv/payments/file1.json").cache()
print("Rows:", raw.count())
# Show the broken line
raw.filter("_corrupt_record IS NOT NULL").select("_corrupt_record").show(truncate=False)
# Use a dot to read a field inside a struct: customer.id
raw.select("txn_id", "customer.id", "amount", "currency", "status", "items").show(4, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Rows: 2039
# +-----------------------------------------------+
# |_corrupt_record                                |
# +-----------------------------------------------+
# |{"txn_id": "P99999", "event_time": "2026-12-05 |
# +-----------------------------------------------+
# 
# +-------+---+---------+--------+--------+-------------------------------------------------------+
# |txn_id |id |amount   |currency|status  |items                                                  |
# +-------+---+---------+--------+--------+-------------------------------------------------------+
# |P00001 |C08|4,560.00 |INR     |success |[{SKU2, 2, 480.0}, {SKU3, 3, 1200.0}]                  |
# |P00001R|C08|4,560.00 |INR     |success |[{SKU2, 2, 480.0}, {SKU3, 3, 1200.0}]                  |
# |P00002 |C15|10,690.00|INR     |FAILED  |[{SKU3, 3, 1200.0}, {SKU4, 1, 90.0}, {SKU5, 2, 3500.0}]|
# |P00003 |C22|90.00    |INR     |SUCCESS |[{SKU4, 1, 90.0}]                                      |
# +-------+---+---------+--------+--------+-------------------------------------------------------+
# only showing top 4 rows
# ```


# MARKDOWN ********************

# ### 2.2 Work on arrays without explode
# `transform`, `filter` and `aggregate` calculate inside each row. There is no shuffle and the row count does not change.

# CELL ********************

# PURPOSE: Calculate inside the items array and keep one row per payment.

basket = raw.filter("_corrupt_record IS NULL").select(
    "txn_id",
    # Number of items
    F.size("items").alias("lines"),
    # aggregate: start at 0 and add quantity x price for every item
    F.expr("aggregate(items, 0D, (acc, x) -> acc + x.qty * x.price)").alias("items_total"),
    # filter: keep only items that cost 1000 or more
    F.expr("filter(items, x -> x.price >= 1000)").alias("premium_items"),
    # transform: change every item into a short text
    F.expr("transform(items, x -> concat(x.sku, ' x', x.qty))").alias("summary"),
    # exists: true if at least one item is SKU5
    F.expr("exists(items, x -> x.sku = 'SKU5')").alias("has_sku5"))
basket.orderBy("txn_id").show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-------+-----+-----------+--------------------------------------+---------------------------+--------+
# |txn_id |lines|items_total|premium_items                         |summary                    |has_sku5|
# +-------+-----+-----------+--------------------------------------+---------------------------+--------+
# |P00001 |2    |4560.0     |[{SKU3, 3, 1200.0}]                   |[SKU2 x2, SKU3 x3]         |false   |
# |P00001R|2    |4560.0     |[{SKU3, 3, 1200.0}]                   |[SKU2 x2, SKU3 x3]         |false   |
# |P00002 |3    |10690.0    |[{SKU3, 3, 1200.0}, {SKU5, 2, 3500.0}]|[SKU3 x3, SKU4 x1, SKU5 x2]|true    |
# |P00003 |1    |90.0       |[]                                    |[SKU4 x1]                  |false   |
# |P00004 |2    |7750.0     |[{SKU5, 2, 3500.0}]                   |[SKU5 x2, SKU1 x3]         |true    |
# +-------+-----+-----------+--------------------------------------+---------------------------+--------+
# only showing top 5 rows
# ```

# MARKDOWN ********************

# ### 2.3 Explode and find products bought together
# Each payment is joined to itself to make product pairs. `a.sku < b.sku` stops the same pair from being counted twice.

# CELL ********************

# PURPOSE: Find which two products are most often in the same payment.

# Remove repeated payments first, so that pairs are not counted twice
lines_df = (raw.filter("_corrupt_record IS NULL").dropDuplicates(["txn_id"])
    # posexplode gives one row per item, plus its position
    .select("txn_id", F.posexplode("items").alias("line_no", "i"))
    .select("txn_id", "line_no", "i.sku", "i.qty", "i.price"))

# Self join on the payment ID creates all product pairs
(lines_df.alias("a").join(lines_df.alias("b"), "txn_id")
    # Keep each pair once: SKU1-SKU2, but not SKU2-SKU1
    .filter("a.sku < b.sku")
    .groupBy(F.col("a.sku").alias("sku_1"), F.col("b.sku").alias("sku_2"))
    # Count in how many payments the pair appears
    .agg(F.countDistinct("txn_id").alias("payments"))
    .orderBy(F.desc("payments"), "sku_1", "sku_2").show(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----+-----+--------+
# |sku_1|sku_2|payments|
# +-----+-----+--------+
# | SKU2| SKU3|     412|
# | SKU3| SKU4|     407|
# | SKU1| SKU5|     400|
# | SKU4| SKU5|     400|
# | SKU1| SKU2|     395|
# +-----+-----+--------+
# only showing top 5 rows
# ```

# MARKDOWN ********************

# ## Part 3: Cleansing with a rule engine

# MARKDOWN ********************

# ### 3.1 Standardise the data
# Amounts such as `1,250.00` are text. Phone numbers are reduced to digits and then masked, so personal data does not reach later tables.

# CELL ********************

# PURPOSE: Convert text to proper types, mask phone numbers and calculate the item total.

# A function, because file 2 needs the same steps later
def standardise(df):
    return (df.filter("_corrupt_record IS NULL")
        # Returns NULL for a bad timestamp instead of an error
        .withColumn("event_time", F.expr("try_to_timestamp(event_time)"))
        .withColumn("received_at", F.expr("try_to_timestamp(received_at)"))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("customer_id", F.col("customer.id"))
        # Keep only the digits 0 to 9
        .withColumn("phone_digits", F.regexp_replace("customer.phone", "[^0-9]", ""))
        # Show only the last 4 digits to protect personal data
        .withColumn("phone_masked", F.concat(F.lit("XXXXXXXX"), F.expr("right(phone_digits, 4)")))
        # Remove the comma, then convert. DECIMAL is exact, so use it for money
        .withColumn("amount", F.expr("try_cast(replace(amount, ',', '') AS DECIMAL(18,2))"))
        .withColumn("status", F.upper(F.trim("status")))
        # Expected amount, used later to check the real amount
        .withColumn("items_total",
                    F.expr("CAST(aggregate(items, 0D, (acc, x) -> acc + x.qty * x.price) AS DECIMAL(18,2))"))
        # Remove the raw columns, including the full phone number
        .drop("customer", "phone_digits", "_corrupt_record"))

std = standardise(raw)
(std.select("txn_id", "customer_id", "phone_masked", "amount", "items_total", "status")
    .orderBy("txn_id").show(4, truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-------+-----------+------------+--------+-----------+-------+
# |txn_id |customer_id|phone_masked|amount  |items_total|status |
# +-------+-----------+------------+--------+-----------+-------+
# |P00001 |C08        |XXXXXXXX0001|4560.00 |4560.00    |SUCCESS|
# |P00001R|C08        |XXXXXXXX0001|4560.00 |4560.00    |SUCCESS|
# |P00002 |C15        |XXXXXXXX0002|10690.00|10690.00   |FAILED |
# |P00003 |C22        |XXXXXXXX0003|90.00   |90.00      |SUCCESS|
# +-------+-----------+------------+--------+-----------+-------+
# only showing top 4 rows
# ```

# MARKDOWN ********************

# ### 3.2 Apply rules from a list
# Rules are data, not code. Every failed rule is recorded, so one row can have several reasons. In a real project the list can come from a table.

# CELL ********************

# PURPOSE: Check every row against a list of rules and record all the failures.

# Each rule = name + the condition that means "failed"
RULES = [
    ("R1 customer missing",          "customer_id IS NULL"),
    ("R2 amount is not a number",    "amount IS NULL"),
    ("R3 amount not above zero",     "amount <= 0"),
    ("R4 amount differs from items", "amount <> items_total"),
    ("R5 unknown currency",          "currency NOT IN ('INR', 'USD')"),
    ("R6 received before the event", "received_at < event_time")]

def apply_rules(df):
    # Create one test per rule: the rule name if it fails, otherwise NULL
    tests = [F.when(F.expr(cond), F.lit(name)) for name, cond in RULES]
    # Put all results in one array, then remove the NULLs
    return (df.withColumn("failed_rules", F.array(*tests))
              .withColumn("failed_rules", F.expr("filter(failed_rules, x -> x IS NOT NULL)")))

# Test each payment once
checked = apply_rules(std.dropDuplicates(["txn_id"]))
# Empty array = no failed rule
valid = checked.filter("size(failed_rules) = 0").drop("failed_rules")
bad = checked.filter("size(failed_rules) > 0")

print("Checked:", checked.count(), "| Valid:", valid.count(), "| Rejected:", bad.count())
# explode gives one row per failed rule, so we can count them
(bad.select(F.explode("failed_rules").alias("rule")).groupBy("rule").count().orderBy("rule")
    .show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Checked: 2013 | Valid: 1979 | Rejected: 34
# +----------------------------+-----+
# |rule                        |count|
# +----------------------------+-----+
# |R1 customer missing         |13   |
# |R2 amount is not a number   |11   |
# |R4 amount differs from items|10   |
# +----------------------------+-----+
# ```

# MARKDOWN ********************

# ### 3.3 Profile every column in one pass
# A single `agg` with generated expressions reads the data once. A loop with one query per column would read it many times.

# CELL ********************

# PURPOSE: Count nulls and distinct values for several columns with one scan.

cols = ["txn_id", "customer_id", "merchant_id", "amount", "currency"]
# Build the list of calculations with a loop
exprs = []
for c in cols:
    exprs += [F.sum(F.col(c).isNull().cast("int")).alias(f"{c}__nulls"),
              F.countDistinct(c).alias(f"{c}__distinct")]
# One agg() call runs all the calculations together
row = checked.agg(*exprs).first()

# Turn the single result row into a readable table
spark.createDataFrame([(c, row[f"{c}__nulls"], row[f"{c}__distinct"]) for c in cols],
                      ["column", "nulls", "distinct_values"]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+-----+---------------+
# |     column|nulls|distinct_values|
# +-----------+-----+---------------+
# |     txn_id|    0|           2013|
# |customer_id|   13|             40|
# |merchant_id|    0|              8|
# |     amount|   11|             16|
# |   currency|    0|              2|
# +-----------+-----+---------------+
# ```

# MARKDOWN ********************

# ## Part 4: Advanced joins and aggregations

# MARKDOWN ********************

# ### 4.1 Effective-date join
# Merchant fees change over time. `lead` turns start dates into ranges, and the join picks the fee that was valid on the payment date.

# CELL ********************

# PURPOSE: Use the merchant fee that was valid on the day of each payment.

# M1 has two fees: 1.50% until 2 December, and 1.20% from 3 December
fees = spark.createDataFrame(
    [("M1", "2026-01-01", 1.50), ("M1", "2026-12-03", 1.20)] +
    [(f"M{n}", "2026-01-01", 2.00) for n in range(2, 9)],
    ["merchant_id", "valid_from", "fee_pct"]).withColumn("valid_from", F.to_date("valid_from"))

# Sort the fees of each merchant by start date
w = Window.partitionBy("merchant_id").orderBy("valid_from")
# lead() reads the next start date, which is the end of the current range
fee_ranges = fees.withColumn("valid_to",
    F.coalesce(F.lead("valid_from").over(w), F.to_date(F.lit("9999-12-31"))))

# Only successful INR payments are charged
paid = valid.filter("status = 'SUCCESS' AND currency = 'INR'")
# Match the merchant, and the date must be inside the valid range
with_fee = (paid.alias("p").join(F.broadcast(fee_ranges).alias("f"),
        (F.col("p.merchant_id") == F.col("f.merchant_id")) &
        (F.col("p.event_date") >= F.col("f.valid_from")) &
        # Use < for the end date, so a day never matches two ranges
        (F.col("p.event_date") < F.col("f.valid_to")))
    .select("p.*", "f.fee_pct")
    # Fee = amount x percentage
    .withColumn("fee", F.round(F.col("amount") * F.col("fee_pct") / 100, 2)))

# Same count before and after = no missing or overlapping ranges
print("Rows before:", paid.count(), "| after:", with_fee.count())
(with_fee.filter("merchant_id = 'M1'").groupBy("event_date", "fee_pct")
    .agg(F.count("*").alias("payments"), F.round(F.sum("fee"), 2).alias("fees"))
    .orderBy("event_date").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Rows before: 1406 | after: 1406
# +----------+-------+--------+--------+
# |event_date|fee_pct|payments|    fees|
# +----------+-------+--------+--------+
# |2026-12-01|    1.5|     181|11563.65|
# |2026-12-02|    1.5|     175| 11266.8|
# |2026-12-03|    1.2|     181| 9320.52|
# |2026-12-04|    1.2|     184| 9315.12|
# |2026-12-05|    1.2|     153|  7930.8|
# +----------+-------+--------+--------+
# ```

# MARKDOWN ********************

# **Check:** the row count must be the same before and after. If it grows, the date ranges overlap. If it falls, a range is missing.

# MARKDOWN ********************

# ### 4.2 Find skew and fix it with salting
# Merchant M1 has most of the rows, so one task would do most of the work. The salt splits M1 into 8 smaller groups, then a second step adds them together.

# CELL ********************

# PURPOSE: Show that one merchant has most of the data, then split its work.

# An empty window covers the full result, so we can calculate a share
share = Window.partitionBy()
(valid.groupBy("merchant_id").count()
    .withColumn("pct", F.round(F.col("count") / F.sum("count").over(share) * 100, 1))
    .orderBy(F.desc("count")).show(3))

# Number of parts for each merchant
SALT = 8
# The salt is a number from 0 to 7 that depends on the payment ID
salted = (valid.withColumn("salt", F.pmod(F.hash("txn_id"), F.lit(SALT)))
    .groupBy("merchant_id", "salt")                               # step 1: many small groups
    .agg(F.sum("amount").alias("part_sum"), F.count("*").alias("part_count"))
    .groupBy("merchant_id")                                       # step 2: final result
    .agg(F.sum("part_sum").alias("total"), F.sum("part_count").alias("payments")))

# The usual way, for comparison
normal = valid.groupBy("merchant_id").agg(F.sum("amount").alias("total"), F.count("*").alias("payments"))
# Both methods must give the same totals
compare = normal.alias("n").join(salted.alias("s"), "merchant_id", "full")
print("Merchants compared:", compare.count(), "| different:",
      compare.filter("NOT (n.total <=> s.total AND n.payments <=> s.payments)").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+-----+----+
# |merchant_id|count| pct|
# +-----------+-----+----+
# |         M1| 1179|59.6|
# |         M3|  115| 5.8|
# |         M4|  115| 5.8|
# +-----------+-----+----+
# only showing top 3 rows
# 
# Merchants compared: 8 | different: 0
# ```

# MARKDOWN ********************

# **When to use salting:** try adaptive query execution first, because it handles most skewed joins for you. Plain sums and counts are also combined early on each executor. Salting helps most with heavy operations per key, or when one key is still too large.

# MARKDOWN ********************

# ### 4.3 Subtotals with rollup
# One query gives the detail, the subtotal per day and the grand total. `grouping_id` shows the level of each row.

# CELL ********************

# PURPOSE: Get the detail, the daily totals and the grand total in one query.

# Use two merchants and two days to keep the output small
(paid.filter("merchant_id IN ('M1', 'M2') AND event_date <= '2026-12-02'")
    # rollup adds subtotal rows, where the merchant or the date is NULL
    .rollup("event_date", "merchant_id")
    # grouping_id: 0 = detail, 1 = day total, 3 = grand total
    .agg(F.grouping_id().alias("level"), F.count("*").alias("payments"), F.sum("amount").alias("amount"))
    # Change the level number into a readable name
    .withColumn("row_type", F.expr("CASE level WHEN 0 THEN 'detail' WHEN 1 THEN 'day total' ELSE 'grand total' END"))
    # Put the grand total (NULL date) at the end
    .orderBy(F.col("event_date").asc_nulls_last(), "level", "merchant_id")
    .select("event_date", "merchant_id", "row_type", "payments", "amount").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +----------+-----------+-----------+--------+----------+
# |event_date|merchant_id|   row_type|payments|    amount|
# +----------+-----------+-----------+--------+----------+
# |2026-12-01|         M1|     detail|     181| 770910.00|
# |2026-12-01|         M2|     detail|      15|  87650.00|
# |2026-12-01|       NULL|  day total|     196| 858560.00|
# |2026-12-02|         M1|     detail|     175| 751120.00|
# |2026-12-02|         M2|     detail|      15|  83180.00|
# |2026-12-02|       NULL|  day total|     190| 834300.00|
# |      NULL|       NULL|grand total|     386|1692860.00|
# +----------+-----------+-----------+--------+----------+
# ```

# MARKDOWN ********************

# ### 4.4 Pivot with conditional totals
# Listing the pivot values saves Spark an extra job to find them, and keeps the columns stable.

# CELL ********************

# PURPOSE: Turn the payment status into columns and calculate the failure rate.

# One row per merchant, one column per status
(valid.groupBy("merchant_id").pivot("status", ["SUCCESS", "FAILED"]).agg(F.count("txn_id"))
    # Failed share of all payments
    .withColumn("failed_pct", F.round(F.col("FAILED") / (F.col("SUCCESS") + F.col("FAILED")) * 100, 1))
    # Highest failure rate first
    .orderBy(F.desc("failed_pct"), "merchant_id").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+-------+------+----------+
# |merchant_id|SUCCESS|FAILED|failed_pct|
# +-----------+-------+------+----------+
# |         M2|     85|    29|      25.4|
# |         M5|     85|    29|      25.4|
# |         M8|     85|    29|      25.4|
# |         M4|     86|    29|      25.2|
# |         M6|     86|    28|      24.6|
# |         M7|     86|    28|      24.6|
# |         M3|     87|    28|      24.3|
# |         M1|    979|   200|      17.0|
# +-----------+-------+------+----------+
# ```

# MARKDOWN ********************

# ### 4.5 Running total, moving average and change from the previous day
# Three window frames in one query: all rows so far, the last 3 days, and the previous row.

# CELL ********************

# PURPOSE: Three window calculations on the daily totals.

# First calculate one row per day
daily = paid.groupBy("event_date").agg(F.sum("amount").alias("amount"))
# Sort by date. There is no partition, so use this only on small results
w = Window.orderBy("event_date")

(daily
    # From the first row up to the current row
    .withColumn("running_total", F.sum("amount").over(w.rowsBetween(Window.unboundedPreceding, 0)))
    # Current row and the two rows before it
    .withColumn("avg_3_days", F.round(F.avg("amount").over(w.rowsBetween(-2, 0)), 2))
    # lag() reads the previous day
    .withColumn("change_pct", F.round(
        (F.col("amount") - F.lag("amount").over(w)) / F.lag("amount").over(w) * 100, 1))
    .orderBy("event_date").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +----------+----------+-------------+----------+----------+
# |event_date|    amount|running_total|avg_3_days|change_pct|
# +----------+----------+-------------+----------+----------+
# |2026-12-01|1367390.00|   1367390.00|1367390.00|      NULL|
# |2026-12-02|1360980.00|   2728370.00|1364185.00|      -0.5|
# |2026-12-03|1393650.00|   4122020.00|1374006.67|       2.4|
# |2026-12-04|1373220.00|   5495240.00|1375950.00|      -1.5|
# |2026-12-05|1194940.00|   6690180.00|1320603.33|     -13.0|
# +----------+----------+-------------+----------+----------+
# ```

# MARKDOWN ********************

# ### 4.6 Customer sessions
# A new session starts when a customer is inactive for more than 2 hours. A running sum of the "new session" flag gives the session number.

# CELL ********************

# PURPOSE: Group each customer's payments into sessions.

# Payments of each customer in time order
w = Window.partitionBy("customer_id").orderBy("event_time", "txn_id")

sessions = (valid
    # Minutes since the previous payment of this customer
    .withColumn("gap_min", (F.col("event_time").cast("long") - F.lag("event_time").over(w).cast("long")) / 60)
    # First payment, or a gap above 120 minutes = 1 (new session)
    .withColumn("is_new", F.when(F.col("gap_min").isNull() | (F.col("gap_min") > 120), 1).otherwise(0))
    # The running sum of the 1s gives the session number
    .withColumn("session_no", F.sum("is_new").over(w.rowsBetween(Window.unboundedPreceding, 0)))
    # One result row per session
    .groupBy("customer_id", "session_no")
    .agg(F.min("event_time").alias("started"), F.count("*").alias("payments"), F.sum("amount").alias("amount")))

print("Sessions:", sessions.count())
sessions.orderBy(F.desc("payments"), "customer_id", "session_no").show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Sessions: 1093
# +-----------+----------+-------------------+--------+--------+
# |customer_id|session_no|started            |payments|amount  |
# +-----------+----------+-------------------+--------+--------+
# |C08        |1         |2026-12-01 00:03:30|3       |9210.00 |
# |C08        |16        |2026-12-03 16:13:30|3       |5230.00 |
# |C11        |10        |2026-12-02 15:54:00|3       |9140.00 |
# |C11        |25        |2026-12-05 08:04:00|3       |20830.00|
# |C15        |5         |2026-12-01 17:33:30|3       |9210.00 |
# +-----------+----------+-------------------+--------+--------+
# only showing top 5 rows
# ```

# MARKDOWN ********************

# ## Part 5: Duplicates, missing and late data

# MARKDOWN ********************

# ### 5.1 Near-duplicate payments
# These rows have different IDs, so `dropDuplicates` cannot find them. The rule is: same customer, merchant and amount within 5 minutes.

# CELL ********************

# PURPOSE: Find possible double payments that have different IDs.

# Group payments with the same customer, merchant and amount
w = (Window.partitionBy("customer_id", "merchant_id", "amount").orderBy("event_time", "txn_id"))

suspects = (valid
    # ID of the previous payment in the group
    .withColumn("previous_txn", F.lag("txn_id").over(w))
    # Seconds between the two payments
    .withColumn("seconds_since", F.col("event_time").cast("long") - F.lag("event_time").over(w).cast("long"))
    # 300 seconds = 5 minutes
    .filter("seconds_since <= 300"))

print("Possible double payments:", suspects.count())
(suspects.select("txn_id", "previous_txn", "customer_id", "merchant_id", "amount", "seconds_since")
    .orderBy("txn_id").show(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Possible double payments: 20
# +-------+------------+-----------+-----------+-------+-------------+
# | txn_id|previous_txn|customer_id|merchant_id| amount|seconds_since|
# +-------+------------+-----------+-----------+-------+-------------+
# |P00001R|      P00001|        C08|         M1|4560.00|          120|
# |P00101R|      P00101|        C37|         M1|2820.00|          120|
# |P00201R|      P00201|        C26|         M1| 480.00|          120|
# |P00301R|      P00301|        C15|         M1|4560.00|          120|
# |P00401R|      P00401|        C04|         M1|2820.00|          120|
# +-------+------------+-----------+-----------+-------+-------------+
# only showing top 5 rows
# ```

# MARKDOWN ********************

# **Discuss:** should these be deleted? Usually not. Flag them for review, because a customer can really pay the same amount twice.

# MARKDOWN ********************

# ### 5.2 Fill missing hours
# Hours without payments do not exist in the data, so averages look too high. Build a full calendar with `sequence`, then left join.

# CELL ********************

# PURPOSE: Show how missing hours change an average, and fix it with a calendar.

# Payments per hour for one merchant. Hours without payments are not there
hourly = (paid.filter("merchant_id = 'M3'")
    .groupBy(F.date_trunc("hour", "event_time").alias("hour")).agg(F.count("*").alias("payments")))

# sequence creates every hour of two days, explode makes one row per hour
calendar = spark.sql("""
    SELECT explode(sequence(TIMESTAMP'2026-12-01 00:00:00', TIMESTAMP'2026-12-02 23:00:00',
                            INTERVAL 1 HOUR)) AS hour""")

# Left join keeps all hours, and a missing hour gets 0 payments
filled = calendar.join(hourly, "hour", "left").withColumn("payments", F.coalesce("payments", F.lit(0)))
# Limit the data to the same two days, for a fair comparison
two_days = hourly.filter("hour < '2026-12-03'")
print("Hours with data:", two_days.count(), "of", filled.count())
# This average is too high, because empty hours are not counted
print("Average per hour, missing hours ignored:", round(two_days.agg(F.avg("payments")).first()[0], 2))
print("Average per hour, missing hours as zero:", round(filled.agg(F.avg("payments")).first()[0], 2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Hours with data: 26 of 48
# Average per hour, missing hours ignored: 1.19
# Average per hour, missing hours as zero: 0.65
# ```

# MARKDOWN ********************

# ### 5.3 Interpolate missing exchange rates
# Forward fill repeats the last value. Interpolation draws a straight line between the known values before and after the gap.

# CELL ********************

# PURPOSE: Fill missing rates on a straight line between two known rates.

# Sample rates. 2 and 3 December are missing
rates = spark.createDataFrame(
    [("2026-12-01", 90.0), ("2026-12-02", None), ("2026-12-03", None), ("2026-12-04", 91.5), ("2026-12-05", 91.2)],
    ["rate_date", "usd_inr"]).withColumn("rate_date", F.to_date("rate_date"))

# before = rows up to today, after = rows from today
before = Window.orderBy("rate_date").rowsBetween(Window.unboundedPreceding, 0)
after = Window.orderBy("rate_date").rowsBetween(0, Window.unboundedFollowing)
# Date of the row, but only when the rate is known
known_date = F.when(F.col("usd_inr").isNotNull(), F.col("rate_date"))

fx = (rates
    # d0 and v0 = last known date and rate before the gap
    .withColumn("d0", F.last(known_date, ignorenulls=True).over(before))
    .withColumn("v0", F.last("usd_inr", ignorenulls=True).over(before))
    # d1 and v1 = next known date and rate after the gap
    .withColumn("d1", F.first(known_date, ignorenulls=True).over(after))
    .withColumn("v1", F.first("usd_inr", ignorenulls=True).over(after))
    # v0 + (difference in rate) x (days passed / days in the gap)
    .withColumn("rate_filled", F.when(F.col("usd_inr").isNotNull(), F.col("usd_inr")).otherwise(
        F.round(F.col("v0") + (F.col("v1") - F.col("v0")) * F.datediff("rate_date", "d0")
                / F.datediff("d1", "d0"), 4)))
    .select("rate_date", "usd_inr", F.col("v0").alias("forward_fill"), "rate_filled"))
fx.orderBy("rate_date").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +----------+-------+------------+-----------+
# | rate_date|usd_inr|forward_fill|rate_filled|
# +----------+-------+------------+-----------+
# |2026-12-01|   90.0|        90.0|       90.0|
# |2026-12-02|   NULL|        90.0|       90.5|
# |2026-12-03|   NULL|        90.0|       91.0|
# |2026-12-04|   91.5|        91.5|       91.5|
# |2026-12-05|   91.2|        91.2|       91.2|
# +----------+-------+------------+-----------+
# ```

# MARKDOWN ********************

# ### 5.4 First load with a control table
# The control table stores the highest `received_at` that was loaded. The next run reads only newer rows.

# CELL ********************

# PURPOSE: First load: save the valid and rejected rows, and remember how far we got.

# Columns of the final table
KEEP = ["txn_id", "event_time", "event_date", "received_at", "customer_id", "phone_masked",
        "merchant_id", "amount", "currency", "status"]

# Keep the latest received version of each payment
def latest_per_key(df):
    w = Window.partitionBy("txn_id").orderBy(F.desc("received_at"))
    return df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# Store the highest received_at. The next load starts after this point
def save_watermark(df):
    high = df.agg(F.max("received_at")).first()[0]
    (spark.createDataFrame([("a2_payments", high)], "table_name string, watermark timestamp")
        .write.format("delta").mode("overwrite").saveAsTable("a2_control"))
    print("Watermark:", high)

# std holds the standardised rows of file 1
source = latest_per_key(std)
first = apply_rules(source)
# Valid rows go to the payments table, with one partition per day
(first.filter("size(failed_rules) = 0").select(*KEEP)
    .write.format("delta").partitionBy("event_date").saveAsTable("a2_payments"))
# Rejected rows go to quarantine with their reasons
(first.filter("size(failed_rules) > 0").select("txn_id", "received_at", "failed_rules")
    .write.format("delta").saveAsTable("a2_quarantine"))
# Save the watermark only after the data is written
save_watermark(source)
print("Loaded:", spark.table("a2_payments").count(), "| Quarantine:", spark.table("a2_quarantine").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Watermark: 2026-12-05 20:40:03
# Loaded: 1979 | Quarantine: 34
# ```

# MARKDOWN ********************

# ## Part 6: Advanced Delta Lake

# MARKDOWN ********************

# ### 6.1 Build the Gold table
# Net amount in INR per day and merchant. USD payments use the filled exchange rate.

# CELL ********************

# PURPOSE: Calculate successful payments per day and merchant, in INR.

# A function, because cell 6.4 uses the same logic
def gold_daily(payments):
    return (payments.filter("status = 'SUCCESS'")
        # Add the exchange rate of the payment date
        .join(F.broadcast(fx), F.col("event_date") == F.col("rate_date"), "left")
        # USD amounts are multiplied by the rate, INR amounts stay the same
        .withColumn("amount_inr", F.when(F.col("currency") == "USD", F.col("amount") * F.col("rate_filled"))
                                   .otherwise(F.col("amount").cast("double")))
        .groupBy("event_date", "merchant_id")
        .agg(F.count("*").alias("payments"), F.round(F.sum("amount_inr"), 2).alias("amount_inr")))

# Build the table for all days
(gold_daily(spark.table("a2_payments")).write.format("delta")
    .partitionBy("event_date").saveAsTable("a2_gold_daily"))

# Show the total per day
(spark.table("a2_gold_daily").groupBy("event_date")
    .agg(F.sum("payments").alias("payments"), F.round(F.sum("amount_inr"), 2).alias("amount_inr"))
    .orderBy("event_date").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +----------+--------+----------+
# |event_date|payments|amount_inr|
# +----------+--------+----------+
# |2026-12-01|     324| 4844090.0|
# |2026-12-02|     322| 5217185.0|
# |2026-12-03|     326| 4917170.0|
# |2026-12-04|     327| 4884990.0|
# |2026-12-05|     280| 4344988.0|
# +----------+--------+----------+
# ```

# MARKDOWN ********************

# ### 6.2 Create file 2: late rows, corrections and new payments
# The late rows belong to old dates but are received on 6 December.

# CELL ********************

# PURPOSE: Create the second file. All its rows were received on 6 December.

# One receive time for the full file
now = datetime(2026, 12, 6, 1, 0)
file2 = [payment(i, received=now) for i in late]                      # late payments
fix = payment(170, received=now); file2.append(fix)                   # correct amount for a rejected row
changed = payment(12, received=now); changed["status"] = "SUCCESS"    # FAILED, later settled
file2.append(changed)
file2 += [payment(i, received=now) for i in (20, 21)]                 # old rows sent again, no change

# Save file 2
notebookutils.fs.put("Files/day4_adv/payments/file2.json", "\n".join(json.dumps(p) for p in file2), True)
print("Lines in file 2:", len(file2), "| late:", len(late))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Lines in file 2: 11 | late: 7
# ```

# MARKDOWN ********************

# ### 6.3 Incremental MERGE that skips unchanged rows
# A row hash avoids rewriting rows whose data did not change. `<=>` is null-safe equality, so NULL equals NULL.

# CELL ********************

# PURPOSE: Load only new rows, and write only what really changed.

# A change in any of these columns means the payment changed
HASH_COLS = ["customer_id", "merchant_id", "amount", "currency", "status"]
# Combine the columns and calculate one hash value per row
def with_hash(df):
    return df.withColumn("row_hash", F.sha2(F.to_json(F.struct(*HASH_COLS)), 256))

# Last received_at that was already loaded
watermark = spark.table("a2_control").first()["watermark"]
# Read file 2 and keep only rows after the watermark
incoming = latest_per_key(standardise(read_payments("Files/day4_adv/payments/file2.json"))
                          .filter(F.col("received_at") > watermark))
# Apply the same rules as in the first load
changes = apply_rules(incoming).filter("size(failed_rules) = 0").select(*KEEP)

# compare with the target and keep only new or really changed rows
target = with_hash(spark.table("a2_payments")).select("txn_id", F.col("row_hash").alias("old_hash"))
# No old hash = insert, different hash = update, same hash = skip
to_merge = (with_hash(changes).join(target, "txn_id", "left")
    .withColumn("action", F.when(F.col("old_hash").isNull(), "insert")
                           .when(F.expr("NOT (row_hash <=> old_hash)"), "update").otherwise("skip"))
    .cache())
to_merge.groupBy("action").count().orderBy("action").show()

# Remove the rows that did not change
source = to_merge.filter("action <> 'skip'").select(*KEEP)
# Days that need a Gold rebuild (used in 6.4)
affected_dates = [r[0] for r in source.select("event_date").distinct().orderBy("event_date").collect()]

# event_date in the condition lets Spark skip other partitions
(DeltaTable.forName(spark, "a2_payments").alias("t")
    .merge(source.alias("s"), "t.event_date = s.event_date AND t.txn_id = s.txn_id")
    .whenMatchedUpdateAll(condition="s.received_at > t.received_at")
    .whenNotMatchedInsertAll()
    .execute())
# Move the watermark only after the MERGE is done
save_watermark(incoming)
print("Rows now:", spark.table("a2_payments").count())
print("Dates to rebuild:", [str(d) for d in affected_dates])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +------+-----+
# |action|count|
# +------+-----+
# |insert|    8|
# |  skip|    2|
# |update|    1|
# +------+-----+
# 
# Watermark: 2026-12-06 01:00:00
# Rows now: 1987
# Dates to rebuild: ['2026-12-01', '2026-12-02']
# ```

# MARKDOWN ********************

# **Note:** P00170 was rejected in the first load and is now accepted, because file 2 has the correct amount. The old quarantine row stays as an audit record.

# MARKDOWN ********************

# ### 6.4 Rebuild only the affected days with replaceWhere
# `replaceWhere` replaces matching partitions in one atomic step. Other days are not touched.

# CELL ********************

# PURPOSE: Recalculate Gold for the changed days only.

# Build a SQL list such as DATE'2026-12-01', DATE'2026-12-02'
date_list = ", ".join(f"DATE'{d}'" for d in affected_dates)
condition = f"event_date IN ({date_list})"

# Recalculate from all the payments of those days
new_gold = gold_daily(spark.table("a2_payments").filter(condition))
# overwrite + replaceWhere replaces only the matching days
(new_gold.write.format("delta").mode("overwrite")
    .option("replaceWhere", condition).saveAsTable("a2_gold_daily"))

# Check: Gold must contain every successful payment
success = spark.table("a2_payments").filter("status = 'SUCCESS'").count()
in_gold = spark.table("a2_gold_daily").agg(F.sum("payments")).first()[0]
print("Successful payments:", success, "| in Gold:", in_gold, "| match:", success == in_gold)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Successful payments: 1588 | in Gold: 1588 | match: True
# ```

# MARKDOWN ********************

# ### 6.5 SCD Type 2 merchant dimension
# Keeps the history of merchant changes. A changed merchant appears twice in the source: once to close the old row and once, with an empty merge key, to insert the new row. One MERGE does both.

# CELL ********************

# PURPOSE: Keep the full history when merchant details change.

cols = "merchant_id string, merchant_name string, city string"
# First version of the merchants
day1 = spark.createDataFrame([("M1", "QuickMart", "Bengaluru"), ("M2", "FreshBasket", "Chennai"),
                              ("M3", "BookNest", "Pune")], cols)
# Second version: M1 moved to another city, and M4 is new
day2 = spark.createDataFrame([("M1", "QuickMart", "Hyderabad"), ("M2", "FreshBasket", "Chennai"),
                              ("M3", "BookNest", "Pune"), ("M4", "GadgetHub", "Mumbai")], cols)

# First load: all rows are current and have no end date
(day1.withColumn("valid_from", F.to_date(F.lit("2026-12-01")))
     .withColumn("valid_to", F.lit(None).cast("date")).withColumn("is_current", F.lit(True))
     .write.format("delta").saveAsTable("a2_dim_merchant"))

def scd2_merge(new, change_date):
    # Compare only with the current rows
    current = spark.table("a2_dim_merchant").filter("is_current")
    # <=> also works with NULL values
    changed = (new.alias("n").join(current.alias("c"), "merchant_id")
        .filter("NOT (n.merchant_name <=> c.merchant_name AND n.city <=> c.city)").select("n.*"))
    # Changed merchants are added a second time, with an empty merge key
    staged = (new.withColumn("merge_key", F.col("merchant_id"))
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string"))))
    (DeltaTable.forName(spark, "a2_dim_merchant").alias("t")
        # The empty key never matches, so that row is inserted as the new version
        .merge(staged.alias("s"), "t.merchant_id = s.merge_key AND t.is_current = true")
        # Close the old row: set the end date and is_current = false
        .whenMatchedUpdate(
            condition="NOT (t.merchant_name <=> s.merchant_name AND t.city <=> s.city)",
            set={"valid_to": f"DATE'{change_date}'", "is_current": "false"})
        # Insert new merchants and the new versions
        .whenNotMatchedInsert(values={
            "merchant_id": "s.merchant_id", "merchant_name": "s.merchant_name", "city": "s.city",
            "valid_from": f"DATE'{change_date}'", "valid_to": "CAST(NULL AS DATE)", "is_current": "true"})
        .execute())

scd2_merge(day2, "2026-12-03")
scd2_merge(day2, "2026-12-03")          # a second run must change nothing
# M1 must have two rows: one closed and one current
spark.table("a2_dim_merchant").orderBy("merchant_id", "valid_from").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+-------------+---------+----------+----------+----------+
# |merchant_id|merchant_name|     city|valid_from|  valid_to|is_current|
# +-----------+-------------+---------+----------+----------+----------+
# |         M1|    QuickMart|Bengaluru|2026-12-01|2026-12-03|     false|
# |         M1|    QuickMart|Hyderabad|2026-12-03|      NULL|      true|
# |         M2|  FreshBasket|  Chennai|2026-12-01|      NULL|      true|
# |         M3|     BookNest|     Pune|2026-12-01|      NULL|      true|
# |         M4|    GadgetHub|   Mumbai|2026-12-03|      NULL|      true|
# +-----------+-------------+---------+----------+----------+----------+
# ```

# MARKDOWN ********************

# ### 6.6 Protect the table with constraints  (Fabric only)
# The second insert has a negative amount, so Delta should reject the whole write.

# CELL ********************

# PURPOSE: Add a rule to the table itself, so no notebook can write a bad amount.

# Delta checks this rule on every write
spark.sql("ALTER TABLE a2_payments ADD CONSTRAINT amount_positive CHECK (amount > 0)")
# Test it with a negative amount. We expect an error
try:
    (spark.table("a2_payments").limit(1).withColumn("amount", F.lit(-5).cast("decimal(18,2)"))
        .write.format("delta").mode("append").saveAsTable("a2_payments"))
    print("Accepted. Check the constraint.")
# Reaching this line means the rule works
except Exception as e:
    print("Blocked by the constraint:", type(e).__name__)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.7 Change data feed  (Fabric only)
# Reads only the rows that changed, with the old and new values. The feed starts from the moment it is turned on, so older versions are not included.

# CELL ********************

# PURPOSE: Read the row-level changes of a table.

# Turn on the feed. Changes are recorded from now on
spark.sql("ALTER TABLE a2_dim_merchant SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
# Current version = the starting point for reading changes
start_version = spark.sql("DESCRIBE HISTORY a2_dim_merchant").agg(F.max("version")).first()[0]

# Make one change to test the feed
spark.sql("UPDATE a2_dim_merchant SET city = 'Kochi' WHERE merchant_id = 'M3' AND is_current")

# readChangeFeed returns the changed rows instead of the full table
(spark.read.format("delta").option("readChangeFeed", "true")
    .option("startingVersion", start_version).table("a2_dim_merchant")
    .select("merchant_id", "city", "_change_type", "_commit_version")
    .orderBy("_commit_version", "_change_type").show())
# expect two rows for M3: update_preimage (Pune) and update_postimage (Kochi)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.8 OPTIMIZE selected partitions and read the metrics  (Fabric only)
# Compacts only recent days. This is cheaper than optimising the full table every time.

# CELL ********************

# PURPOSE: Compact only the recent days and check the result.

# Number of files before
print("Files before:", spark.sql("DESCRIBE DETAIL a2_payments").first()["numFiles"])
# WHERE must use the partition column (event_date)
spark.sql("""
    OPTIMIZE a2_payments
    WHERE event_date >= DATE'2026-12-04'
    ZORDER BY (customer_id) VORDER
""")
# Number of files after
print("Files after :", spark.sql("DESCRIBE DETAIL a2_payments").first()["numFiles"])

# operationMetrics shows the files removed and added
(spark.sql("DESCRIBE HISTORY a2_payments")
    .select("version", "operation", "operationMetrics").orderBy(F.desc("version")).show(5, truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.9 Prove partition pruning with the query plan  (Fabric only)
# Compare the two plans. The first filter is on the partition column, so Spark can skip whole folders. The second wraps the column in a function, which can prevent pruning.

# CELL ********************

# PURPOSE: Compare a filter that can skip folders with one that may not.

# Direct filter on the partition column
good = spark.table("a2_payments").filter("event_date = DATE'2026-12-03'")
# A function around the column can stop Spark from skipping folders
poor = spark.table("a2_payments").filter("date_format(event_date, 'yyyyMMdd') = '20261203'")
# Both return the same rows, but the work can be different
print("Same result:", good.count() == poor.count())
good.explain("formatted")        # look for PartitionFilters
poor.explain("formatted")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Part 7: Controlled schema evolution

# MARKDOWN ********************

# ### 7.1 Schema drift detector
# Compares an incoming schema with the target before anything is written, and decides what to do with each difference.

# CELL ********************

# PURPOSE: Compare the new columns with the table before writing anything.

# New columns that the data owner has approved
APPROVED = {"upi_app"}

# Returns one line per difference: column, old type, new type, action
def check_drift(incoming, target):
    new, old = dict(incoming.dtypes), dict(target.dtypes)
    report = []
    for c in sorted(set(new) | set(old)):
        # New column: accept it only if it is approved
        if c not in old:
            report.append((c, None, new[c], "ACCEPT" if c in APPROVED else "BLOCK"))
        # Column is missing in the new data: warn only
        elif c not in new:
            report.append((c, old[c], None, "WARN"))
        # The data type changed: block
        elif new[c] != old[c]:
            report.append((c, old[c], new[c], "BLOCK"))
    return report

# Two test versions: v2 is safe, v3 has several problems
tgt = spark.table("a2_payments")
v2 = tgt.limit(3).withColumn("txn_id", F.concat("txn_id", F.lit("-V2"))).withColumn("upi_app", F.lit("AppOne"))
v3 = v2.withColumn("amount", F.col("amount").cast("string")).withColumn("debug_flag", F.lit(1)).drop("phone_masked")

# Show the report for both versions
for name, df in [("Version 2", v2), ("Version 3", v3)]:
    print(name)
    (spark.createDataFrame(check_drift(df, tgt), "column string, old_type string, new_type string, action string")
        .show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Version 2
# +-------+--------+--------+------+
# |column |old_type|new_type|action|
# +-------+--------+--------+------+
# |upi_app|NULL    |string  |ACCEPT|
# +-------+--------+--------+------+
# 
# Version 3
# +------------+-------------+--------+------+
# |column      |old_type     |new_type|action|
# +------------+-------------+--------+------+
# |amount      |decimal(18,2)|string  |BLOCK |
# |debug_flag  |NULL         |int     |BLOCK |
# |phone_masked|string       |NULL    |WARN  |
# |upi_app     |NULL         |string  |ACCEPT|
# +------------+-------------+--------+------+
# ```

# MARKDOWN ********************

# ### 7.2 Write only when the drift is safe
# Version 2 is accepted with `mergeSchema`. Version 3 is stopped before it reaches the table.

# CELL ********************

# PURPOSE: Use the report to decide whether to write.

def safe_append(df, table):
    # Check first, write later
    report = check_drift(df, spark.table(table))
    # List the columns that must be reviewed
    blocked = [r[0] for r in report if r[3] == "BLOCK"]
    if blocked:
        print("BLOCKED, columns to review:", blocked)
        return
    # mergeSchema adds the approved column
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
    print("Appended", df.count(), "rows, new columns:", [r[0] for r in report if r[3] == "ACCEPT"])

# v2 is written, v3 is stopped
safe_append(v2, "a2_payments")
safe_append(v3, "a2_payments")
# Only the 3 new rows have a value in upi_app
(spark.table("a2_payments").groupBy(F.col("upi_app").isNotNull().alias("has_upi_app")).count()
    .orderBy("has_upi_app").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Appended 3 rows, new columns: ['upi_app']
# BLOCKED, columns to review: ['amount', 'debug_flag']
# +-----------+-----+
# |has_upi_app|count|
# +-----------+-----+
# |      false| 1987|
# |       true|    3|
# +-----------+-----+
# ```

# MARKDOWN ********************

# ## Part 8: Challenge queries
# 
# Give participants only the questions first. Use `a2_payments` without the version 2 test rows: `pay = spark.table("a2_payments").filter("upi_app IS NULL")`.
# 
# 1. Which customers are in the top 3 by successful INR amount on **each** day?
# 2. Which customers increased their daily successful INR spend three days in a row?
# 3. What is the median and 95th percentile payment amount per merchant?
# 4. Which customers had 2 or more failed payments in a row?
# 5. Which customers make up the top 20% of successful INR spend (Pareto)?

# MARKDOWN ********************

# ### 8.1 Solution: top 3 per day
# `dense_rank` keeps ties. `row_number` would drop one of them at random.

# CELL ********************

# PURPOSE: Question 1: top 3 customers of each day.

# Leave out the test rows from Part 7
pay = spark.table("a2_payments").filter("upi_app IS NULL")
# Only successful INR payments
ok = pay.filter("status = 'SUCCESS' AND currency = 'INR'")

# Rank inside each day, highest amount first
w = Window.partitionBy("event_date").orderBy(F.desc("amount"))
# First add up per customer and day
(ok.groupBy("event_date", "customer_id").agg(F.sum("amount").alias("amount"))
    # dense_rank gives the same rank to equal amounts
    .withColumn("rank", F.dense_rank().over(w)).filter("rank <= 3")
    .orderBy("event_date", "rank", "customer_id").show(6))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +----------+-----------+--------+----+
# |event_date|customer_id|  amount|rank|
# +----------+-----------+--------+----+
# |2026-12-01|        C13|60620.00|   1|
# |2026-12-01|        C25|54850.00|   2|
# |2026-12-01|        C39|44690.00|   3|
# |2026-12-02|        C33|54280.00|   1|
# |2026-12-02|        C05|45520.00|   2|
# |2026-12-02|        C23|43460.00|   3|
# +----------+-----------+--------+----+
# only showing top 6 rows
# ```

# MARKDOWN ********************

# ### 8.2 Solution: three increases in a row
# First total per day, then compare each day with the three days before it.

# CELL ********************

# PURPOSE: Question 2: customers whose spend went up three days in a row.

# Total per customer and day
by_day = ok.groupBy("customer_id", "event_date").agg(F.sum("amount").alias("amount"))
w = Window.partitionBy("customer_id").orderBy("event_date")

(by_day
    # lag(3), lag(2) and lag(1) read the three days before the current day
    .withColumn("day_1", F.lag("amount", 3).over(w))
    .withColumn("day_2", F.lag("amount", 2).over(w))
    .withColumn("day_3", F.lag("amount", 1).over(w))
    # Start date, to check that no day is missing
    .withColumn("first_date", F.lag("event_date", 3).over(w))
    # The 4 days must follow each other and every amount must be higher
    .filter((F.datediff("event_date", "first_date") == 3) &
            (F.col("day_1") < F.col("day_2")) & (F.col("day_2") < F.col("day_3")) &
            (F.col("day_3") < F.col("amount")))
    # The current row is day 4
    .select("customer_id", "first_date", "day_1", "day_2", "day_3", F.col("amount").alias("day_4"))
    .orderBy("customer_id", "first_date").show(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+----------+--------+--------+--------+--------+
# |customer_id|first_date|   day_1|   day_2|   day_3|   day_4|
# +-----------+----------+--------+--------+--------+--------+
# |        C21|2026-12-01|29100.00|32250.00|33380.00|40780.00|
# +-----------+----------+--------+--------+--------+--------+
# ```

# MARKDOWN ********************

# ### 8.3 Solution: median and 95th percentile
# `percentile` is exact. On very large tables use `percentile_approx`, which needs much less memory.

# CELL ********************

# PURPOSE: Question 3: typical and very high payment amounts per merchant.

(ok.groupBy("merchant_id")
    # 0.5 = median: half of the payments are lower
    .agg(F.expr("percentile(amount, 0.5)").alias("median"),
         # 0.95 = 95% of the payments are at or below this amount
         F.round(F.expr("percentile(amount, 0.95)"), 2).alias("p95"),
         F.max("amount").alias("max"))
    .orderBy("merchant_id").show(4))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+------+-------+--------+
# |merchant_id|median|    p95|     max|
# +-----------+------+-------+--------+
# |         M1|3630.0|11710.0|11710.00|
# |         M2|4415.0|11710.0|11710.00|
# |         M3|4415.0|11710.0|11710.00|
# |         M4|4560.0|11710.0|11710.00|
# +-----------+------+-------+--------+
# only showing top 4 rows
# ```

# MARKDOWN ********************

# ### 8.4 Solution: failed payments in a row
# This is a "gaps and islands" problem. The difference between two row numbers is constant inside one unbroken run.

# CELL ********************

# PURPOSE: Question 4: customers with 2 or more failed payments in a row.

# Number all the payments of a customer
w_all = Window.partitionBy("customer_id").orderBy("event_time", "txn_id")
# Number the payments of a customer separately for each status
w_status = Window.partitionBy("customer_id", "status").orderBy("event_time", "txn_id")

# The difference of the two numbers stays the same inside one run
runs = (pay.withColumn("grp", F.row_number().over(w_all) - F.row_number().over(w_status))
    # Keep only the failed runs
    .filter("status = 'FAILED'")
    # One row per run
    .groupBy("customer_id", "grp")
    .agg(F.count("*").alias("failed_in_a_row"), F.min("event_time").alias("from_time"))
    # A run needs at least 2 failures
    .filter("failed_in_a_row >= 2"))
print("Runs found:", runs.count())
runs.orderBy(F.desc("failed_in_a_row"), "customer_id", "from_time").drop("grp").show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# Runs found: 35
# +-----------+---------------+-------------------+
# |customer_id|failed_in_a_row|from_time          |
# +-----------+---------------+-------------------+
# |C07        |2              |2026-12-01 08:17:00|
# |C07        |2              |2026-12-01 21:07:00|
# |C07        |2              |2026-12-02 09:57:00|
# |C07        |2              |2026-12-02 22:47:00|
# |C07        |2              |2026-12-03 11:37:00|
# +-----------+---------------+-------------------+
# only showing top 5 rows
# ```

# MARKDOWN ********************

# ### 8.5 Solution: customers behind the top 20% of spend
# The running share is checked before the current customer, so the customer who crosses the 20% line is included.

# CELL ********************

# PURPOSE: Question 5: the customers who make up the first 20% of spend.

# Total per customer
spend = ok.groupBy("customer_id").agg(F.sum("amount").alias("amount"))
# Grand total as a Python value
total = spend.agg(F.sum("amount")).first()[0]
# Running sum from the biggest customer down
w = Window.orderBy(F.desc("amount"), "customer_id").rowsBetween(Window.unboundedPreceding, 0)

(spend.withColumn("running", F.sum("amount").over(w))
    # Running share of the grand total
    .withColumn("share_pct", F.round(F.col("running") / F.lit(total) * 100, 1))
    # running - amount = the total before this customer
    .filter((F.col("running") - F.col("amount")) < F.lit(total) * F.lit(0.2))
    .orderBy(F.desc("amount"), "customer_id").select("customer_id", "amount", "share_pct").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# **Expected result**
# ```text
# +-----------+---------+---------+
# |customer_id|   amount|share_pct|
# +-----------+---------+---------+
# |        C13|226780.00|      3.4|
# |        C33|217210.00|      6.6|
# |        C03|216580.00|      9.8|
# |        C23|216100.00|     13.1|
# |        C15|201030.00|     16.1|
# |        C05|195750.00|     19.0|
# |        C25|195750.00|     21.9|
# +-----------+---------+---------+
# ```

# MARKDOWN ********************

# ## Wrap-up
# 
# | Question | Short answer |
# |---|---|
# | Why use an explicit schema? | It is faster, and the types do not change from file to file |
# | How do you find duplicates that have different IDs? | Compare business columns inside a time window |
# | How does late data correct an old day? | MERGE the rows, then rebuild only the affected dates |
# | Why is a merge key left empty in SCD Type 2? | The row cannot match, so MERGE inserts it as the new version |
# | When is salting needed? | When one key is too large and adaptive execution is not enough |
# 
# Select **Stop session** when you finish, so the notebook does not keep using capacity.
