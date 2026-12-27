# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "warehouse": {
# META       "default_warehouse": "f8612c79-dc33-a415-47d5-f4582a155c90",
# META       "known_warehouses": [
# META         {
# META           "id": "f8612c79-dc33-a415-47d5-f4582a155c90",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

result = notebookutils.notebook.run(
    "Notebook8",
    600,
    {},
    "a33981ec-faeb-4089-9386-d4618c761c45"
)
print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run Notebook8

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
