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

# # NB02 · Transform Bronze → Silver with data-quality rules
# **Called by:** `PL_Master_Insurance` after all ingest children finish (dependency chain).
# 
# Rules for claims:
# | Rule | Bad example | Goes to |
# |---|---|---|
# | `policy_id` must be present | C…901 | `silver_claims_rejects` |
# | `claim_amount` must be > 0 | C…902 | `silver_claims_rejects` |
# | policy must exist in policies | C…903 | `silver_claims_rejects` |
# 
# If rejected rows exceed `max_reject_pct` % the notebook **fails on purpose** (a quality gate). Exit value: JSON with counts.

# PARAMETERS CELL ********************

# Parameters (toggle this cell as the PARAMETER cell)
run_date        = "2025-12-15"
max_reject_pct  = 20               # quality gate: fail if more than this % of claims are rejected
pipeline_run_id = "manual"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from pyspark.sql import functions as F

max_reject_pct = float(max_reject_pct)
d = F.lit(run_date).cast("date")

# Fail with a clear message if an ingest has not run yet
missing = [t for t in ("bronze_policies", "bronze_claims", "bronze_payments") if not spark.catalog.tableExists(t)]
if missing:
    raise Exception(f"Missing bronze tables: {missing}. Run NB01 with entity = 'all' (or PL_Batch_Core) first, "
                    f"and check LH_Insurance is the default lakehouse.")

pol = spark.table("bronze_policies").where(F.col("load_date") == d)
clm = spark.table("bronze_claims").where(F.col("load_date") == d)
pay = spark.table("bronze_payments").where(F.col("load_date") == d)
counts = {"policies": pol.count(), "claims": clm.count(), "payments": pay.count()}
print("bronze rows:", counts)
empty = [k for k, v in counts.items() if v == 0]
if empty:
    raise Exception(f"No bronze rows for {run_date} in: {empty}. Run NB00 and NB01 (entity = 'all') for this run_date first.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Data-quality classification
known = pol.select("policy_id").withColumn("policy_found", F.lit(1))
chk = (clm.join(known, "policy_id", "left")
          .withColumn("reject_reason",
              F.when(F.col("policy_id").isNull(), "Missing policy_id")
               .when(F.col("claim_amount") <= 0, "Non-positive claim_amount")
               .when(F.col("policy_found").isNull(), "Unknown policy_id")))

good    = chk.where(F.col("reject_reason").isNull()).drop("reject_reason", "policy_found")
rejects = chk.where(F.col("reject_reason").isNotNull()).drop("policy_found")

total, n_good, n_rej = clm.count(), good.count(), rejects.count()
reject_pct = round(100.0 * n_rej / total, 2) if total else 0.0
print(f"claims={total} good={n_good} rejected={n_rej} ({reject_pct}%)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Idempotent writes for this run_date
def write_day(df, table):
    df = df.withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    if spark.catalog.tableExists(table):
        spark.sql(f"DELETE FROM {table} WHERE load_date = DATE'{run_date}'")
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
    else:
        df.write.format("delta").mode("overwrite").saveAsTable(table)

write_day(pol.select("policy_id", "customer_name", "product", "region", "premium", "status", "load_date"), "silver_policies")
write_day(good.select("claim_id", "policy_id", "claim_date", "claim_amount", "claim_status", "load_date"), "silver_claims")
write_day(rejects.select("claim_id", "policy_id", "claim_date", "claim_amount", "claim_status", "reject_reason", "load_date"), "silver_claims_rejects")
write_day(pay.select("payment_id", "claim_id", "payment_date", "paid_amount", "load_date"), "silver_payments")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Quality gate: too many rejects -> fail the activity (pipeline On fail path runs)
if reject_pct > max_reject_pct:
    raise Exception(f"Quality gate failed: {reject_pct}% rejected > {max_reject_pct}% allowed")

notebookutils.notebook.exit(json.dumps({"status": "Succeeded", "run_date": run_date,
                                        "claims": total, "good": n_good,
                                        "rejected": n_rej, "reject_pct": reject_pct}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
