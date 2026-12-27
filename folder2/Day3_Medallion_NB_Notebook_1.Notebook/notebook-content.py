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

# CELL ********************

# ==========================================================
# BRONZE LAYER: raw ingestion (no transformations)
# Goal: land the source files as-is in Delta tables, plus an audit column.
# ==========================================================

from pyspark.sql import functions as F

# --- Visits (CSV) ---
# header=True -> first row is used as column names.
# No schema inference, so every column is loaded as a string (typical for bronze;
# types are enforced later in the silver layer).
# ingested_at -> load timestamp, useful for lineage and auditing.
visits_raw = (spark.read.option("header", True)
              .csv("Files/landing/visits.csv")
              .withColumn("ingested_at", F.current_timestamp()))

# Persist as a managed Delta table in the lakehouse.
# mode("overwrite") = full refresh on each run (re-runs are safe, but history is
# replaced; use Delta time travel if you need earlier versions).
visits_raw.write.format("delta").mode("overwrite").saveAsTable("bronze_visits")

# --- Patients (JSON) ---
# multiline=True -> the file is a normal pretty-printed JSON (array/object spread
# over several lines), not JSON Lines (one record per line).
# Nested fields (e.g. address, allergies) are kept as structs/arrays.
patients_raw = (spark.read.option("multiline", True)
                .json("Files/landing/patients.json")
                .withColumn("ingested_at", F.current_timestamp()))
patients_raw.write.format("delta").mode("overwrite").saveAsTable("bronze_patients")

# Sanity check: row counts for visits and patients (output: 9 visits, 5 patients).
# Note: .count() re-runs the read; read from the saved tables if you need exact matches.
print(visits_raw.count(), patients_raw.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================================
# SILVER LAYER: cleaned, typed and validated data
# Goal: fix quality issues and enforce proper data types.
# ==========================================================

# --- Visits cleaning ---
silver_visits = (spark.table("bronze_visits")
    # Remove duplicate visits: keep one row per visit_id.
    .dropDuplicates(["visit_id"])
    # Drop orphan visits that have no patient reference.
    .filter(F.col("patient_id").isNotNull())
    # Standardise department codes (trim spaces + upper case), e.g. " card " -> "CARD",
    # so they join correctly with the departments reference data.
    .withColumn("department_code", F.upper(F.trim("department_code")))
    # Convert visit_date from string to a real DATE type.
    .withColumn("visit_date", F.to_date("visit_date"))
    # Convert cost from string to double so it can be summed.
    .withColumn("cost", F.col("cost").cast("double"))
    # Business rule: costs cannot be negative (also removes rows whose cost failed to cast).
    .filter(F.col("cost") >= 0))
silver_visits.write.format("delta").mode("overwrite").saveAsTable("silver_visits")

# --- Patients flattening ---
# Select only the needed columns and flatten the nested JSON:
# address.city / address.state become top-level columns,
# and the allergies array is reduced to a simple count.
silver_patients = spark.table("bronze_patients").select(
    "patient_id", "name", "gender",
    F.col("address.city").alias("city"),
    F.col("address.state").alias("state"),
    F.size("allergies").alias("allergy_count"))
silver_patients.write.format("delta").mode("overwrite").saveAsTable("silver_patients")

# Row counts after cleaning (output: 6 visits, 5 patients).
# Visits dropped from 9 to 6 because of duplicates / null patients / invalid cost.
print(silver_visits.count(), silver_patients.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================================
# GOLD LAYER: business-ready aggregates
# Goal: a department-level summary for reporting / dashboards.
# ==========================================================

# Reference data from ADLS (shortcut) with department code -> department name.
departments = (spark.read.option("header", True)
               .csv("Files/ref_adls/departments.csv"))

gold = (spark.table("silver_visits")
    # LEFT join keeps all visits even if a department code is missing in the reference data.
    .join(departments, "department_code", "left")
    .groupBy("department_code", "department_name")
    .agg(F.count("*").alias("visits"),                       # total visits
         F.countDistinct("patient_id").alias("patients"),    # unique patients
         F.sum("cost").alias("total_cost")))                 # total revenue/cost
gold.write.format("delta").mode("overwrite").saveAsTable("gold_department_summary")

# Show the summary sorted by department code.
gold.orderBy("department_code").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- DELTA LAKE DEMO: ACID UPDATE
# MAGIC -- Add 100 to the cost of visit V001. Delta supports row-level UPDATE,
# MAGIC -- which creates a new table version (version 1) in the transaction log.
# MAGIC UPDATE silver_visits SET cost = cost + 100 WHERE visit_id = 'V001'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- Show the Delta transaction log for silver_visits.
# MAGIC -- Expect: version 0 = initial CREATE OR REPLACE TABLE AS SELECT (6 rows),
# MAGIC --         version 1 = the UPDATE above (1 row updated).
# MAGIC DESCRIBE HISTORY silver_visits

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC -- TIME TRAVEL: compare the cost of V001 before and after the update.
# MAGIC -- VERSION AS OF 0 reads the table as it was originally (cost = 1500);
# MAGIC -- the current version shows the updated value (cost = 1600).
# MAGIC SELECT 'before' AS v, cost FROM silver_visits VERSION AS OF 0 WHERE visit_id = 'V001'
# MAGIC UNION ALL
# MAGIC SELECT 'now', cost FROM silver_visits WHERE visit_id = 'V001'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ==========================================================
# MANAGED vs EXTERNAL DELTA TABLES
# ==========================================================

# Read the existing silver Delta table.
df = spark.table("silver_visits")

# STEP 1: MANAGED table.
# Spark/Fabric controls both metadata and data files (stored under Tables/).
# Dropping the table deletes the data as well.
df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("demo_managed")

# STEP 2: EXTERNAL Delta data.
# Written to a folder path under Files/ and not registered in the catalog.
# Only the files exist; deleting the folder is the only way to remove the data.
df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("Files/external/demo_external")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read the external Delta data directly by its folder path
# (no table name is needed, because it is not registered in the catalog).
external_df = spark.read \
    .format("delta") \
    .load("Files/external/demo_external")

# Display the records in an interactive table.
display(external_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Verify the managed table.
# DESCRIBE TABLE EXTENDED shows schema plus metadata; check that
# Type = MANAGED and Location points to the Tables/ area of the lakehouse.
spark.sql(
    "DESCRIBE TABLE EXTENDED demo_managed"
).show(50, False)   # show up to 50 rows, do not truncate long values

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Verify the external Delta folder.
# Lists the folder contents under Files/.
from notebookutils import mssparkutils

mssparkutils.fs.ls("Files/external/demo_external")

# You should see the parquet data files and the _delta_log directory.
# (Several parquet files appear because the overwrite was written more than once;
#  the older ones are kept until VACUUM removes them.)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Re-read the external Delta data and confirm the row count (expected: 6).
external_df = spark.read \
    .format("delta") \
    .load("Files/external/demo_external")

print("External records:", external_df.count())

display(external_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# List the files in the external folder, one name per line.
from notebookutils import mssparkutils

files = mssparkutils.fs.ls("Files/external/demo_external")

for f in files:
    print(f.name)

# You should find the _delta_log directory and the Delta (parquet) data files.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
