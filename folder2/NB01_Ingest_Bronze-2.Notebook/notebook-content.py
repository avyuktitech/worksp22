# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "73c1d488-2ea0-4683-a652-e46d75af2bc2",
# META       "default_lakehouse_name": "LH_Insurance",
# META       "default_lakehouse_workspace_id": "a33981ec-faeb-4089-9386-d4618c761c45",
# META       "known_lakehouses": [
# META         {
# META           "id": "73c1d488-2ea0-4683-a652-e46d75af2bc2"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB01 · Ingest to Bronze (run by hand, or called by the child pipeline)
# **Run by hand:** keep `entity = "all"` → loads policies, claims and payments in one run.
# **Called by:** `PL_Child_Ingest` → Notebook activity → base parameters `run_date`, `entity` (one entity), `force_fail`, `pipeline_run_id`.
# 
# What it shows in class:
# 1. A **parameter cell** – values from the pipeline replace these defaults at run time.
# 2. **Idempotent load** – rerunning the same `run_date` replaces that day, never duplicates.
# 3. **Fail fast** – missing file, empty file or `force_fail = True` raises an error → the activity fails → pipeline **retry** and **On fail** path kick in.
# 4. **Exit value** – a JSON string the pipeline reads with `@json(activity('NB_Ingest').output.result.exitValue).rows`.
# 
# Order for manual runs: **NB00 → NB01 → NB02**.

# PARAMETERS CELL ********************

# Parameters (toggle this cell as the PARAMETER cell)
run_date        = "2025-12-15"     # yyyy-MM-dd
entity          = "all"            # all | policies | claims | payments
force_fail      = False            # True = raise an error on purpose (retry / alert demo)
pipeline_run_id = "manual"         # pass @pipeline().RunId from the pipeline

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from pyspark.sql import functions as F

# The pipeline passes every parameter as text -> normalise the values
force_fail = str(force_fail).strip().lower() in ("true", "1", "yes")
entity     = str(entity).strip().lower()

ALL_ENTITIES = ["policies", "claims", "payments"]
entities = ALL_ENTITIES if entity == "all" else [entity]
if any(e not in ALL_ENTITIES for e in entities):
    raise Exception(f"Unknown entity '{entity}'. Use all, policies, claims or payments.")

ymd = run_date.replace("-", "")
print(f"run_date={run_date} entities={entities}")

if force_fail:
    raise Exception(f"FORCED FAILURE for {entity} on {run_date} (demo of retry and alerting)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def ingest(e):
    path  = f"Files/landing/{e}/{e}_{ymd}.csv"
    table = f"bronze_{e}"

    # 1) Read the file - a missing file raises an error on purpose
    try:
        df = spark.read.option("header", True).option("inferSchema", True).csv(path)
    except Exception as ex:
        raise Exception(f"Source file not found or unreadable: {path}. Run NB00 for {run_date} first.") from ex

    rows = df.count()
    if rows == 0:
        raise Exception(f"Source file is empty: {path}")

    # 2) Add load metadata (lineage)
    df = (df.withColumn("load_date", F.lit(run_date).cast("date"))
            .withColumn("source_file", F.lit(path))
            .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
            .withColumn("ingested_at", F.current_timestamp()))

    # 3) Idempotent write: remove this load_date, then append
    if spark.catalog.tableExists(table):
        spark.sql(f"DELETE FROM {table} WHERE load_date = DATE'{run_date}'")
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
    else:
        df.write.format("delta").mode("overwrite").saveAsTable(table)

    print(f"{rows:>4} rows loaded into {table} for {run_date}")
    return rows

results = {e: ingest(e) for e in entities}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 4) Return a result to the pipeline (must be the LAST cell that runs)
notebookutils.notebook.exit(json.dumps({"status": "Succeeded", "entity": entity, "run_date": run_date,
                                        "rows": sum(results.values()), "by_entity": results}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
