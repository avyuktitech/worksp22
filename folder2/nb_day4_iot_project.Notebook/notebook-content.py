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

# # Mini Project 2: IoT Sensor Medallion Lakehouse
# Attach `LH_Day4` as the default lakehouse, then run the cells from top to bottom.
# 
# **Warning:** step 2 drops `bronze_iot`, `silver_iot`, `gold_iot_hourly` and `quarantine_iot` so that the project starts clean.

# MARKDOWN ********************

# ## Step 1: Create three batches of JSON

# CELL ********************

# PURPOSE: Create three JSON files that act like three deliveries from the sensors.

import json
from datetime import datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Build one sensor reading as a dictionary
def reading(d, t, value, delay_sec=5, received=None, extra=None):
    r = {"device_id": f"DEV{d:02d}", "event_time": t.strftime("%Y-%m-%d %H:%M:%S"),
         "temperature": value, "humidity": 40.5 + d,
         "received_at": (received or t + timedelta(seconds=delay_sec)).strftime("%Y-%m-%d %H:%M:%S")}
    # Add the extra firmware fields when they exist
    r.update(extra or {})
    return r

# Create one day for 10 devices, with one reading every 10 minutes
def day_batch(day, slots, new_fields=False):
    ok, held_back, bad = [], [], []
    for d in range(1, 11):
        for k in range(slots):
            n = (d - 1) * slots + k
            t = day + timedelta(minutes=10 * k)
            # Normal temperature, calculated by formula
            good = 60.0 + d + (k % 12) * 0.5
            # Every 50th value is missing, and every 200th is a wrong value (999)
            value = None if n % 50 == 0 else (999.0 if n % 200 == 7 else good)
            extra = {"fw_version": "2.1", "vibration": 1.5 + d / 10} if new_fields and d > 5 else None
            row = reading(d, t, value, extra=extra)
            # Remember the wrong values, so a later batch can send the corrections
            if n % 200 == 7:
                bad.append((d, t, good))
            if n % 30 == 3:
                held_back.append((d, t, value))            # arrives in the next batch
                continue
            ok.append(row)
            if n % 40 == 0:
                ok.append(reading(d, t, value, delay_sec=60, extra=extra))      # repeated
    return ok, held_back, bad

# Batch 1 and 2 are full days, batch 3 has 6 hours and new fields
d14, d15, d16 = datetime(2026, 12, 14), datetime(2026, 12, 15), datetime(2026, 12, 16)
b1, late1, bad1 = day_batch(d14, 144)
b2, late2, _ = day_batch(d15, 144)
b3, _, _ = day_batch(d16, 36, new_fields=True)

b2 += [reading(d, t, v, received=datetime(2026, 12, 16, 0, 10)) for d, t, v in late1]   # late rows
b2 += [reading(d, t, v, received=datetime(2026, 12, 16, 0, 10)) for d, t, v in bad1]    # corrections
b3 += [reading(d, t, v, received=datetime(2026, 12, 16, 6, 10)) for d, t, v in late2]   # late rows
b3 += [reading(d, d14, 70.0, received=datetime(2026, 12, 17, 6, 0)) for d in range(1, 6)]  # too late

# Write one JSON object per line, one folder per batch
for i, rows in enumerate([b1, b2, b3], start=1):
    text = "\n".join(json.dumps(r) for r in rows)
    notebookutils.fs.put(f"Files/iot/landing/batch_{i}/readings.json", text, True)
    print(f"Batch {i}: {len(rows)} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2: Bronze load

# CELL ********************

# PURPOSE: Bronze: store the raw data as it arrived and block unknown columns.

# Columns we always expect
EXPECTED = {"device_id", "event_time", "temperature", "humidity", "received_at"}
# New columns that the data owner has approved
APPROVED_NEW = {"fw_version", "vibration"}

def load_bronze(batch_id):
    # Safe re-run: skip the batch if it is already loaded
    if spark.catalog.tableExists("bronze_iot"):
        if spark.table("bronze_iot").filter(F.col("batch_id") == batch_id).limit(1).count() > 0:
            print(f"Bronze: batch {batch_id} is already loaded, skipped")
            return
    # Read the files of this batch
    df = spark.read.json(f"Files/iot/landing/batch_{batch_id}/")
    # Anything that is not expected and not approved stops the load
    unknown = set(df.columns) - EXPECTED - APPROVED_NEW
    if unknown:
        raise ValueError(f"New columns need approval: {unknown}")
    new_cols = set(df.columns) & APPROVED_NEW
    if new_cols:
        print("Bronze: accepted new columns", sorted(new_cols))
    # Add tracking columns, then append. mergeSchema accepts approved columns
    (df.withColumn("batch_id", F.lit(batch_id))
       .withColumn("loaded_at", F.current_timestamp())
       .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("bronze_iot"))
    print(f"Bronze: batch {batch_id} loaded, {df.count()} rows")

# start clean, so the notebook can be run again from the top
for t in ["bronze_iot", "silver_iot", "gold_iot_hourly", "quarantine_iot"]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")

# Load the first batch
load_bronze(1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3: Silver load with MERGE

# CELL ********************

# PURPOSE: Silver: check, de-duplicate, fill gaps and merge one batch.

spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")   # MERGE may add columns
# Readings that arrive later than this go to quarantine
MAX_LATE_HOURS = 48

def load_silver(batch_id):
    # Take only this batch from Bronze and convert the text to timestamps
    df = (spark.table("bronze_iot").filter(F.col("batch_id") == batch_id).drop("loaded_at")
        .withColumn("event_time", F.expr("try_to_timestamp(event_time)"))
        .withColumn("received_at", F.expr("try_to_timestamp(received_at)"))
        .withColumn("event_date", F.to_date("event_time"))
        # Delay in hours = (received - event) in seconds / 3600
        .withColumn("delay_hours", F.round(
            (F.col("received_at").cast("long") - F.col("event_time").cast("long")) / 3600, 2)))

    # 1. checks
    df = df.withColumn("reason",
        F.when(F.col("device_id").isNull() | F.col("event_time").isNull(), "missing key")
         .when(~F.col("temperature").between(-20, 150), "out of range")
         .when(F.col("delay_hours") > MAX_LATE_HOURS, "too late"))
    # Rows with a reason are rejected, all others continue
    bad = df.filter("reason IS NOT NULL")
    good = df.filter("reason IS NULL").drop("reason")

    # 2. replace this batch in quarantine, so a re-run does not add the rows twice
    if spark.catalog.tableExists("quarantine_iot"):
        DeltaTable.forName(spark, "quarantine_iot").delete(F.col("batch_id") == batch_id)
    (bad.select("device_id", "event_time", "temperature", "received_at", "batch_id", "reason")
        .write.format("delta").mode("append").saveAsTable("quarantine_iot"))

    # 3. keep the latest version of each key
    w = Window.partitionBy("device_id", "event_time").orderBy(F.desc("received_at"))
    # Row number 1 = the latest version of each reading
    good = good.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    # 4. fill a missing temperature from the previous 3 readings
    # Current row and up to 3 rows before it, per device
    prev = Window.partitionBy("device_id").orderBy("event_time").rowsBetween(-3, 0)
    good = (good.withColumn("temp_imputed", F.col("temperature").isNull())
                .withColumn("temperature", F.last("temperature", ignorenulls=True).over(prev)))

    # 5. first load creates the table, later loads use MERGE
    if not spark.catalog.tableExists("silver_iot"):
        good.write.format("delta").partitionBy("event_date").saveAsTable("silver_iot")
    else:
        (DeltaTable.forName(spark, "silver_iot").alias("t")
            .merge(good.alias("s"),
                   """t.event_date = s.event_date
                      AND t.device_id = s.device_id
                      AND t.event_time = s.event_time""")
            # Update only when the new row was received later
            .whenMatchedUpdateAll(condition="s.received_at > t.received_at")
            # New readings are inserted
            .whenNotMatchedInsertAll()
            .execute())
    print(f"Silver: batch {batch_id} done, {spark.table('silver_iot').count()} rows in total")

# Load batch 1, then check the quarantine and the filled values
load_silver(1)
spark.table("quarantine_iot").groupBy("batch_id", "reason").count().show()
print("Filled temperatures:",
      spark.table("silver_iot").filter("temp_imputed AND temperature IS NOT NULL").count())
print("Still missing      :", spark.table("silver_iot").filter("temperature IS NULL").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4: Gold hourly aggregates

# CELL ********************

# PURPOSE: Gold: hourly summary per device. Recalculate only the hours that changed.

def load_gold(batch_id):
    # Round the event time down to the hour
    silver = spark.table("silver_iot").withColumn("event_hour", F.date_trunc("hour", "event_time"))
    # Device-hours that received rows in this batch
    touched = silver.filter(F.col("batch_id") == batch_id).select("device_id", "event_hour").distinct()

    # left_semi keeps only the touched hours, but with ALL their readings
    hourly = (silver.join(touched, ["device_id", "event_hour"], "left_semi")
        .groupBy("device_id", "event_hour")
        .agg(F.count("*").alias("readings"),
             F.round(F.avg("temperature"), 2).alias("avg_temp"),
             F.min("temperature").alias("min_temp"),
             F.max("temperature").alias("max_temp"),
             # 6 readings per hour are expected, so 6 = 100%
             F.round(F.count("*") / 6 * 100, 1).alias("completeness_pct"))
        .withColumn("event_date", F.to_date("event_hour")))

    # First run creates the table, later runs merge into it
    if not spark.catalog.tableExists("gold_iot_hourly"):
        hourly.write.format("delta").saveAsTable("gold_iot_hourly")
    else:
        (DeltaTable.forName(spark, "gold_iot_hourly").alias("t")
            .merge(hourly.alias("s"), "t.device_id = s.device_id AND t.event_hour = s.event_hour")
            # Replace the old result of an hour with the new one
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    total = spark.table("gold_iot_hourly").count()
    print(f"Gold: {touched.count()} device-hours refreshed, {total} rows in total")

# Build Gold for batch 1 and show the first hours of one device
load_gold(1)
(spark.table("gold_iot_hourly").filter("device_id = 'DEV01'").orderBy("event_hour")
    .select("event_hour", "readings", "avg_temp", "max_temp", "completeness_pct")
    .show(3, truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Batch 2, with late rows and corrections

# CELL ********************

# PURPOSE: Run all three layers for batch 2, which contains late rows and corrected values.

# One function runs Bronze, Silver and Gold in the right order
def run_batch(batch_id):
    load_bronze(batch_id)
    load_silver(batch_id)
    load_gold(batch_id)

run_batch(2)
# Compare with Step 4: the old hours should now have 6 readings
(spark.table("gold_iot_hourly").filter("device_id = 'DEV01'").orderBy("event_hour")
    .select("event_hour", "readings", "avg_temp", "max_temp", "completeness_pct")
    .show(3, truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Batch 3, with new fields

# CELL ********************

# PURPOSE: Run batch 3. It has two new columns and five rows that are too late.

run_batch(3)
# Count the rejected rows by batch and reason
spark.table("quarantine_iot").groupBy("batch_id", "reason").count().orderBy("batch_id", "reason").show()
# Only newer firmware sends fw_version, so older rows are NULL
(spark.table("silver_iot").groupBy("event_date")
    .agg(F.count("*").alias("rows"), F.count("fw_version").alias("rows_with_fw_version"))
    .orderBy("event_date").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5: Re-run batch 3

# CELL ********************

# PURPOSE: Run batch 3 again to prove that nothing is loaded twice.

run_batch(3)
# The totals must be the same as in the previous cell
print("Quarantine rows:", spark.table("quarantine_iot").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 6: Checks between Silver and Gold

# CELL ********************

# PURPOSE: Data-quality checks. If one fails, the notebook stops.

# Load both tables once
silver, gold = spark.table("silver_iot"), spark.table("gold_iot_hourly")

# A key that appears more than once is a duplicate
dup_keys = silver.groupBy("device_id", "event_time").count().filter("count > 1").count()
null_keys = silver.filter("device_id IS NULL OR event_time IS NULL").count()
out_of_range = silver.filter("temperature < -20 OR temperature > 150").count()
# Percentage of rows that still have no temperature
null_pct = round(silver.filter("temperature IS NULL").count() / silver.count() * 100, 2)
# Every Silver row must be counted once in Gold, so the difference is 0
count_diff = silver.count() - gold.agg(F.sum("readings")).first()[0]

# Each check: name, measured value, True or False
checks = [("Duplicate keys in Silver", dup_keys, dup_keys == 0),
          ("Null keys in Silver", null_keys, null_keys == 0),
          ("Temperature out of range", out_of_range, out_of_range == 0),
          ("Null temperature % (limit 1)", null_pct, null_pct <= 1),
          ("Silver rows minus Gold readings", count_diff, count_diff == 0)]

# Print PASS or FAIL for each check
for name, value, passed in checks:
    print(f"{'PASS' if passed else 'FAIL'}  {name}: {value}")

# An exception makes the pipeline activity fail, so bad data goes no further
if not all(c[2] for c in checks):
    raise Exception("Data-quality checks failed. Do not refresh the report.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 7: Build a 5 million row table

# CELL ********************

# PURPOSE: Create a large table for a realistic performance test.

# 5,000 sensors x 144 readings a day x 7 days = 5,040,000 rows
DEVICES, SLOTS = 5000, 144 * 7
# Switch off automatic file improvements for the "before" measurement
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "false")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")

# Calculate the device, time and temperature from the row id
big = (spark.range(DEVICES * SLOTS)
    .withColumn("device_id", F.format_string("DEV%05d", (F.col("id") % DEVICES).cast("int")))
    .withColumn("slot", F.floor(F.col("id") / DEVICES).cast("int"))
    .withColumn("event_time", F.expr("timestampadd(MINUTE, slot * 10, TIMESTAMP'2026-12-08 00:00:00')"))
    .withColumn("event_date", F.to_date("event_time"))
    .withColumn("temperature", 60 + F.col("id") % 37 * 0.5)
    .drop("id", "slot"))

# 60 tasks x 7 date partitions = about 420 small files
(big.repartition(60).write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .partitionBy("event_date").saveAsTable("silver_iot_big"))
print("Rows:", spark.table("silver_iot_big").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 7: Time the hourly query before and after

# CELL ********************

# PURPOSE: Measure the same query before and after OPTIMIZE.

import time, statistics

# Run the query 5 times and return the middle value in seconds
def time_query(sql, runs=5):
    times = []
    for _ in range(runs):
        start = time.time()
        spark.sql(sql).collect()
        times.append(time.time() - start)
    return round(statistics.median(times), 2)

# One device on one day: a typical report query
Q = """SELECT date_trunc('hour', event_time) AS event_hour, avg(temperature) AS avg_temp
       FROM silver_iot_big
       WHERE event_date = DATE'2026-12-10' AND device_id = 'DEV00042'
       GROUP BY date_trunc('hour', event_time)"""

# Current number of files in the table
def files(): return spark.sql("DESCRIBE DETAIL silver_iot_big").first()["numFiles"]

# Measure before
timings = [("Before", files(), time_query(Q))]
# Combine files, keep each device together and apply V-Order
spark.sql("OPTIMIZE silver_iot_big ZORDER BY (device_id) VORDER")
# Measure after and show both rows
timings.append(("After OPTIMIZE", files(), time_query(Q)))
spark.createDataFrame(timings, ["step", "files", "seconds"]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
