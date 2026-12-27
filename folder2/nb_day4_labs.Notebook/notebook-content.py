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

# # Day 4 labs 3, 4 and 5 (with solutions)
# Attach `LH_Day4` as the default lakehouse, then run the cells from top to bottom.

# MARKDOWN ********************

# ## Lab 3 setup: Create the trip files

# CELL ********************

# PURPOSE: Create the trip and driver files. The data comes from a formula, so everyone gets the same rows.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# First line = column names
lines = ["trip_id,driver_id,distance_km,fare,payment,trip_date,updated_at"]
for i in range(1, 201):
    distance = 3 + (i * 7) % 25
    fare = "" if i % 20 == 0 else str(distance * 14 + 40)        # missing fare
    if i % 40 == 0:
        distance = -1                                            # bad distance
    payment = ["upi", "UPI ", "Card", "cash"][i % 4]             # mixed formats
    day = f"2026-12-{1 + i % 5:02d}"
    # Build one CSV line. The driver number goes from D1 to D8
    line = f"T{i:04d},D{1 + i % 8},{distance},{fare},{payment},{day},{day} 23:00:00"
    lines.append(line)
    if i % 25 == 0:
        lines.append(line)                                       # duplicate row

# D8 is left out on purpose, so one driver has no details
drivers = ["driver_id,city,rating", "D1,Bengaluru,4.8", "D2,Bengaluru,4.5", "D3,Chennai,4.6",
           "D4,Chennai,4.1", "D5,Mumbai,4.9", "D6,Mumbai,4.3", "D7,Hyderabad,4.7"]

# Join the lines and save both files in the lakehouse
notebookutils.fs.put("Files/day4/raw/trips.csv", "\n".join(lines), True)
notebookutils.fs.put("Files/day4/raw/drivers.csv", "\n".join(drivers), True)
print("Trip rows written:", len(lines) - 1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 3 solution: Clean the trips

# CELL ********************

# PURPOSE: Tasks 1 to 6: read, de-duplicate, fix types, reject bad rows and fill missing fares.

# Task 1: read both files as text
raw = spark.read.option("header", True).csv("Files/day4/raw/trips.csv")
drivers_df = spark.read.option("header", True).csv("Files/day4/raw/drivers.csv")

# A function, because Lab 4 uses the same cleaning steps
def clean_trips(df):
    return (df
        .withColumn("distance_km", F.expr("try_cast(distance_km AS DOUBLE)"))
        .withColumn("fare", F.expr("try_cast(fare AS DOUBLE)"))
        # Task 3: " UPI " and "upi" both become "UPI"
        .withColumn("payment", F.upper(F.trim("payment")))
        .withColumn("trip_date", F.to_date("trip_date"))
        .withColumn("updated_at", F.to_timestamp("updated_at")))

# Task 2: remove identical rows, then convert the types
typed = clean_trips(raw.dropDuplicates())
# Task 4: a trip must have a distance above zero
valid = typed.filter("distance_km > 0")
rejected = typed.filter("distance_km IS NULL OR distance_km <= 0")

valid = (valid
    # Task 5: flag the missing fares first, then fill them with the formula
    .withColumn("fare_imputed", F.col("fare").isNull())
    .withColumn("fare", F.coalesce("fare", F.col("distance_km") * 14 + 40)))

# Check the numbers: valid + rejected = distinct
print("Raw:", raw.count(), "| Distinct:", typed.count(),
      "| Valid:", valid.count(), "| Rejected:", rejected.count(),
      "| Fares filled:", valid.filter("fare_imputed").count())

# Task 6: drivers in the trips that are missing from the driver file
valid.join(drivers_df, "driver_id", "left_anti").groupBy("driver_id").count().show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 3 solution: Save Silver and Gold

# CELL ********************

# PURPOSE: Tasks 7 and 8: add the city, save Silver, then build the daily Gold summary.

# Left join keeps trips even when the driver is unknown
def add_city(df):
    return (df.join(F.broadcast(drivers_df.select("driver_id", "city")), "driver_id", "left")
              # Missing city becomes "Unknown"
              .withColumn("city", F.coalesce("city", F.lit("Unknown")))
              # Fix the column order, so every load has the same structure
              .select("trip_id", "driver_id", "city", "distance_km", "fare", "fare_imputed",
                      "payment", "trip_date", "updated_at"))

# Save the clean trips as the Silver table
(add_city(valid).write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("silver_trips"))

# Gold: one row per city and day
gold = (spark.table("silver_trips").groupBy("city", "trip_date")
    .agg(F.count("*").alias("trips"),
         F.sum("distance_km").alias("total_km"),
         F.sum("fare").alias("total_fare")))
(gold.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("gold_city_daily"))

# Check: the trips must add up to 195
(spark.table("gold_city_daily").groupBy("city")
    .agg(F.sum("trips").alias("trips"), F.sum("total_fare").alias("total_fare"))
    .orderBy("city").show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 4 setup: Create the second batch

# CELL ********************

# PURPOSE: Create the next day's file with updates, new trips, a repeat and an old record.

hdr = "trip_id,driver_id,distance_km,fare,payment,trip_date,updated_at"
# b2 collects all the lines of batch 2
b2 = [hdr]

for i in range(11, 21):                       # 10 existing trips, fare corrected by +50
    distance = 3 + (i * 7) % 25
    b2.append(f"T{i:04d},D{1 + i % 8},{distance},{distance * 14 + 90},UPI,"
              f"2026-12-{1 + i % 5:02d},2026-12-06 09:00:00")

for i in range(201, 221):                     # 20 new trips
    distance = 3 + (i * 7) % 25
    b2.append(f"T{i:04d},D{1 + i % 8},{distance},{distance * 14 + 40},CARD,"
              f"2026-12-06,2026-12-06 09:00:00")

b2.append("T0205,D6,13,500,CARD,2026-12-06,2026-12-06 11:00:00")    # newer version of T0205
b2.append("T0030,D7,13,1,CASH,2026-12-01,2026-11-30 08:00:00")      # outdated record

# Save the batch 2 file
notebookutils.fs.put("Files/day4/raw/trips_batch2.csv", "\n".join(b2), True)
print("Rows in batch 2:", len(b2) - 1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 4 solution: Prepare the source

# CELL ********************

# PURPOSE: Tasks 1 and 2: clean batch 2 and keep one row per trip.

# Use the same cleaning function as Lab 3
batch2 = clean_trips(spark.read.option("header", True).csv("Files/day4/raw/trips_batch2.csv"))

# Latest updated_at first for each trip
w = Window.partitionBy("trip_id").orderBy(F.desc("updated_at"))
# MERGE needs one source row per key, so keep only row number 1
updates = (batch2.filter("distance_km > 0")
    .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    .withColumn("fare_imputed", F.col("fare").isNull())
    .withColumn("fare", F.coalesce("fare", F.col("distance_km") * 14 + 40)))
# Add the city, so the columns match silver_trips
updates = add_city(updates)

print("Source rows:", batch2.count(), "| After de-duplication:", updates.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 4 solution: MERGE

# CELL ********************

# PURPOSE: Task 3: update changed trips and insert new ones in one step.

from delta.tables import DeltaTable

# A function, so we can run the same MERGE twice
def merge_trips(source):
    target = DeltaTable.forName(spark, "silver_trips")
    (target.alias("t")
        # Match source (s) and target (t) on the key
        .merge(source.alias("s"), "t.trip_id = s.trip_id")
        # Update only when the source row is newer. This blocks outdated records
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
        # No match in the target = new trip
        .whenNotMatchedInsertAll()
        # Nothing happens until execute() is called
        .execute())

before = spark.table("silver_trips").count()
merge_trips(updates)
# Expect 195 before and 215 after (20 new trips)
print("Before:", before, "| After:", spark.table("silver_trips").count())

# Check one updated, one unchanged and one new trip
(spark.table("silver_trips")
    .filter("trip_id IN ('T0011', 'T0030', 'T0205')")
    .select("trip_id", "fare", "updated_at").orderBy("trip_id").show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 4 solution: Prove it is safe to re-run

# CELL ********************

# PURPOSE: Task 5: run the same MERGE again. The row count must stay 215.

# No source row is newer now, so nothing is updated or inserted
merge_trips(updates)
print("After second run:", spark.table("silver_trips").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 4 solution: History and time travel

# CELL ********************

# PURPOSE: Task 4: read the MERGE metrics and look at an older version of the table.

# Delta keeps one history row for every write
(spark.sql("DESCRIBE HISTORY silver_trips")
    # Show only the MERGE operations
    .filter("operation = 'MERGE'")
    .select("version", "operation",
            F.col("operationMetrics.numTargetRowsInserted").alias("inserted"),
            F.col("operationMetrics.numTargetRowsUpdated").alias("updated"))
    .orderBy("version").show())

# read the table as it was before the first MERGE
# Find the version number of the first MERGE
first_merge = (spark.sql("DESCRIBE HISTORY silver_trips").filter("operation = 'MERGE'")
               .agg(F.min("version")).first()[0])
print("Rows before the first MERGE:",
      # VERSION AS OF reads the table as it was at that version
      spark.sql(f"SELECT count(*) FROM silver_trips VERSION AS OF {first_merge - 1}").first()[0])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 5.1: Build a table with many small files

# CELL ********************

# PURPOSE: Create 3 million rows in 400 small files. This is our slow starting point.

ROWS = 3_000_000
# Switch off the automatic file improvements, so we can see the problem
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "false")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
spark.conf.set("spark.sql.parquet.vorder.default", "false")

# Every column is calculated from the row id
big = (spark.range(ROWS)
    .withColumn("trip_id", F.concat(F.lit("B"), F.col("id").cast("string")))
    .withColumn("driver_id", F.concat(F.lit("D"), (F.col("id") * 37 % 2000).cast("string")))
    .withColumn("distance_km", (3 + F.col("id") % 25).cast("double"))
    .withColumn("fare", F.col("distance_km") * 14 + 40)
    .withColumn("trip_date", F.expr("date_add(DATE'2026-11-01', CAST(id % 30 AS INT))"))
    .drop("id"))

# 400 partitions = about 400 files
(big.repartition(400).write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable("trips_big"))
print("Rows:", spark.table("trips_big").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 5.2: Timing helper

# CELL ********************

# PURPOSE: Helper functions and the two test queries used in the next cells.

import time, statistics

# Run a query 5 times and return the middle value in seconds
def time_query(sql, runs=5):
    times = []
    for _ in range(runs):
        start = time.time()
        # collect() forces Spark to run the query
        spark.sql(sql).collect()
        times.append(time.time() - start)
    return round(statistics.median(times), 2)

# Read the current number of files of a table
def num_files(table):
    return spark.sql(f"DESCRIBE DETAIL {table}").first()["numFiles"]

# Query 1: one driver only (a selective filter)
Q_DRIVER = """SELECT trip_date, count(*) AS trips, sum(fare) AS fare
              FROM trips_big WHERE driver_id = 'D185' GROUP BY trip_date"""
# Query 2: the full table
Q_ALL = "SELECT trip_date, sum(fare) AS fare FROM trips_big GROUP BY trip_date"

# The measurements are collected here
results = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 5.3: Measure before

# CELL ********************

# PURPOSE: Measure both queries before any optimisation.

# Save: step name, number of files, time of query 1, time of query 2
results.append(("Before OPTIMIZE", num_files("trips_big"), time_query(Q_DRIVER), time_query(Q_ALL)))
print(results[-1])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 5.4: OPTIMIZE and measure

# CELL ********************

# PURPOSE: Combine the small files, then measure the same queries again.

# OPTIMIZE changes the files, not the data
spark.sql("OPTIMIZE trips_big")
# Same measurement as before
results.append(("After OPTIMIZE", num_files("trips_big"), time_query(Q_DRIVER), time_query(Q_ALL)))
print(results[-1])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 5.5: ZORDER and V-Order

# CELL ********************

# PURPOSE: Sort the data by driver inside the files, then compare all three steps.

# ZORDER BY keeps rows of the same driver together, so Spark can skip files
spark.sql("OPTIMIZE trips_big ZORDER BY (driver_id) VORDER")
results.append(("After ZORDER + VORDER", num_files("trips_big"),
                time_query(Q_DRIVER), time_query(Q_ALL)))

# Show the three measurements as one table
(spark.createDataFrame(results, ["step", "files", "driver_query_sec", "full_query_sec"])
    .show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Lab 5.6: Preview VACUUM

# CELL ********************

# PURPOSE: List old files that VACUUM would delete. DRY RUN deletes nothing.

# 168 hours = 7 days. Do not go below this on real tables
spark.sql("VACUUM trips_big RETAIN 168 HOURS DRY RUN").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
