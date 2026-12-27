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

# # NB00 · Generate sample insurance files (Day 7 · DP-700)
# Creates small CSV files in the **default lakehouse** (`LH_Insurance`) under `Files/landing/<entity>/`.
# 
# | Entity | File name pattern | Rows |
# |---|---|---|
# | policies | `policies_YYYYMMDD.csv` | 20 |
# | claims | `claims_YYYYMMDD.csv` | 40 + 3 bad rows |
# | payments | `payments_YYYYMMDD.csv` | 30 |
# 
# **Before running:** attach `LH_Insurance` as the default lakehouse (Explorer > Lakehouses > Add).
# Run it again with another `run_date` to create another day's files. Set `entities = "claims"` to drop only a late claims file (used for the event-trigger demo).

# PARAMETERS CELL ********************

# Parameters (toggle this cell as the PARAMETER cell)
run_date = "2025-12-15"                       # business date of the batch, yyyy-MM-dd
entities = "policies,claims,payments"         # comma-separated list of files to create

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os, random, datetime

random.seed(int(run_date.replace("-", "")))   # same date -> same data, every time
ymd  = run_date.replace("-", "")
base = "/lakehouse/default/Files/landing"     # local mount of the default lakehouse
wanted = [e.strip() for e in entities.split(",") if e.strip()]

products = ["Motor", "Health", "Home", "Travel"]
regions  = ["South", "North", "West", "East"]

def write_csv(entity, header, rows):
    folder = f"{base}/{entity}"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/{entity}_{ymd}.csv"
    with open(path, "w") as f:
        f.write(",".join(header) + "\n")
        for r in rows:
            f.write(",".join("" if v is None else str(v) for v in r) + "\n")
    print(f"wrote {len(rows):>3} rows -> Files/landing/{entity}/{entity}_{ymd}.csv")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

policies = [(f"P{i:04d}", f"Customer {i}", products[i % 4], regions[i % 4],
             round(5000 + i * 750.0, 2), "Active") for i in range(1, 21)]

claims = []
for i in range(1, 41):
    p = policies[(i * 7) % 20][0]
    claims.append((f"C{ymd}{i:03d}", p, run_date, round(random.uniform(1000, 90000), 2),
                   random.choice(["Open", "Approved", "Rejected"])))
# three deliberately bad rows -> they must end up in the reject table, not in the fact
claims.append((f"C{ymd}901", None,    run_date, 5000.00, "Open"))     # missing policy
claims.append((f"C{ymd}902", "P0003", run_date, -250.00, "Open"))     # negative amount
claims.append((f"C{ymd}903", "P9999", run_date, 1200.00, "Open"))     # unknown policy

payments = [(f"Y{ymd}{i:03d}", claims[i - 1][0], run_date,
             round(claims[i - 1][3] * 0.5, 2)) for i in range(1, 31)]

if "policies" in wanted:
    write_csv("policies", ["policy_id", "customer_name", "product", "region", "premium", "status"], policies)
if "claims" in wanted:
    write_csv("claims", ["claim_id", "policy_id", "claim_date", "claim_amount", "claim_status"], claims)
if "payments" in wanted:
    write_csv("payments", ["payment_id", "claim_id", "payment_date", "paid_amount"], payments)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Check what landed
for e in wanted:
    print(e, notebookutils.fs.ls(f"Files/landing/{e}"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
