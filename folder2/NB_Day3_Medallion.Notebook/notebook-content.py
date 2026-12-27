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

# ---------- Bronze layer: raw ingestion (no transformations) ----------
# Read the raw visits CSV

from pyspark.sql import functions as F

visits_raw = (spark.read.option("header", True)
              .csv("Files/landing/visits.csv")
              .withColumn("ingested_at", F.current_timestamp()))

# Persist as a Delta table in the lakehouse.

visits_raw.write.format("delta").mode("overwrite").saveAsTable("bronze_visits")

patients_raw = (spark.read.option("multiline", True)
                .json("Files/landing/patients.json")
                .withColumn("ingested_at", F.current_timestamp()))
patients_raw.write.format("delta").mode("overwrite").saveAsTable("bronze_patients")

print(visits_raw.count(), patients_raw.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_visits = (spark.table("bronze_visits")
    .dropDuplicates(["visit_id"])
    .filter(F.col("patient_id").isNotNull())
    .withColumn("department_code", F.upper(F.trim("department_code")))
    .withColumn("visit_date", F.to_date("visit_date"))
    .withColumn("cost", F.col("cost").cast("double"))
    .filter(F.col("cost") >= 0))
silver_visits.write.format("delta").mode("overwrite").saveAsTable("silver_visits")

silver_patients = spark.table("bronze_patients").select(
    "patient_id", "name", "gender",
    F.col("address.city").alias("city"),
    F.col("address.state").alias("state"),
    F.size("allergies").alias("allergy_count"))
silver_patients.write.format("delta").mode("overwrite").saveAsTable("silver_patients")

print(silver_visits.count(), silver_patients.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

departments = (spark.read.option("header", True)
               .csv("Files/ref_adls/departments.csv"))

gold = (spark.table("silver_visits")
    .join(departments, "department_code", "left")
    .groupBy("department_code", "department_name")
    .agg(F.count("*").alias("visits"),
         F.countDistinct("patient_id").alias("patients"),
         F.sum("cost").alias("total_cost")))
gold.write.format("delta").mode("overwrite").saveAsTable("gold_department_summary")
gold.orderBy("department_code").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC UPDATE silver_visits SET cost = cost + 100 WHERE visit_id = 'V001'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC DESCRIBE HISTORY silver_visits

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT 'before' AS v, cost FROM silver_visits VERSION AS OF 0 WHERE visit_id = 'V001'
# MAGIC UNION ALL
# MAGIC SELECT 'now', cost FROM silver_visits WHERE visit_id = 'V001'

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read existing Delta table
df = spark.table("silver_visits")

# STEP 1: Create MANAGED Delta table under Tables
df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("demo_managed")

# STEP 2: Save EXTERNAL Delta data under Files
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

# Read Delta data directly from Files

external_df = spark.read \
    .format("delta") \
    .load("Files/external/demo_external")

# Display records
display(external_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Verify the managed table

spark.sql(
    "DESCRIBE TABLE EXTENDED demo_managed"
).show(50, False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#Verify the external Delta folder

from notebookutils import mssparkutils

mssparkutils.fs.ls("Files/external/demo_external")

#You should see the Delta files and _delta_log directory. 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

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

#Verify the folder

from notebookutils import mssparkutils

files = mssparkutils.fs.ls("Files/external/demo_external")

for f in files:
    print(f.name)

#You should find the _delta_log directory and Delta data files.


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
