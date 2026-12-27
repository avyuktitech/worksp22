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

# # Day 4 demos 1 to 7
# Attach `LH_Day4` as the default lakehouse, then run the cells from top to bottom.

# MARKDOWN ********************

# ## Demo 1: Check the session

# CELL ********************

print("Spark version :", spark.version)
print("V-Order       :", spark.conf.get("spark.sql.parquet.vorder.default", "not set"))
print("ANSI mode     :", spark.conf.get("spark.sql.ansi.enabled"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.1: Create the raw files

# CELL ********************

customers_csv = """customer_id,name,city,segment
C01, asha rao ,bengaluru,Retail
C02,Ravi Kumar,CHENNAI,Retail
C03,meena s,Mumbai ,Corporate
C04,John D,,Corporate
C05,Fatima Ali,Hyderabad,Retail
"""
sales_csv = """order_id,customer_id,product,qty,price,order_date
O1001,C01,Laptop,1,55000,2026-12-01
O1002,C02,Mouse,2,700,2026-12-01
O1003,C03,Monitor,3,12000,2026-12-02
O1003,C03,Monitor,3,12000,2026-12-02
O1004,C04,Laptop,two,55000,2026-12-02
O1005,C05,Keyboard,1,,2026-12-03
O1006,C09,Mouse,5,700,2026-12-03
O1007,C01,Monitor,1,12000,03/12/2026
O1008,,Mouse,1,700,2026-12-04
O1009,C02,Laptop,2,54000,2026-12-04
O1010,C05,Mouse,-1,700,2026-12-04
"""
notebookutils.fs.put("Files/day4/raw/customers.csv", customers_csv, True)
notebookutils.fs.put("Files/day4/raw/sales.csv", sales_csv, True)
print("Files created")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.2: Read and inspect

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

raw_sales = spark.read.option("header", True).csv("Files/day4/raw/sales.csv")
raw_customers = spark.read.option("header", True).csv("Files/day4/raw/customers.csv")

raw_sales.printSchema()
raw_sales.show(truncate=False)
print("Rows:", raw_sales.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.3: select, filter, withColumn

# CELL ********************

typed_demo = (raw_sales
    .withColumn("qty", F.expr("try_cast(qty AS INT)"))
    .withColumn("price", F.expr("try_cast(price AS DOUBLE)"))
    .withColumn("amount", F.col("qty") * F.col("price")))

big_orders = (typed_demo
    .select("order_id", "product", "qty", "amount")
    .filter(F.col("amount") > 20000))

big_orders.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.4: The same query in SQL

# CELL ********************

typed_demo.createOrReplaceTempView("v_sales")
spark.sql("""
    SELECT order_id, product, qty, amount
    FROM v_sales
    WHERE amount > 20000
""").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 3.1: Clean customers

# CELL ********************

customers = (raw_customers
    .withColumn("name", F.initcap(F.trim("name")))
    .withColumn("city", F.coalesce(F.initcap(F.trim("city")), F.lit("Unknown"))))
customers.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 3.2: Fix types, dates and missing prices

# CELL ********************

products = spark.createDataFrame(
    [("Laptop", "Computers", 55000.0), ("Monitor", "Computers", 12000.0),
     ("Mouse", "Accessories", 700.0), ("Keyboard", "Accessories", 1500.0)],
    ["product", "category", "list_price"])

typed = (raw_sales
    .dropDuplicates()
    .withColumn("qty", F.expr("try_cast(qty AS INT)"))
    .withColumn("price", F.expr("try_cast(price AS DOUBLE)"))
    .withColumn("order_date", F.to_date(F.coalesce(
        F.expr("try_to_timestamp(order_date, 'yyyy-MM-dd')"),
        F.expr("try_to_timestamp(order_date, 'dd/MM/yyyy')"))))
    .join(F.broadcast(products), "product", "left")
    .withColumn("price_filled", F.col("price").isNull())
    .withColumn("price", F.coalesce("price", "list_price"))
    .drop("list_price"))

typed.orderBy("order_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 3.3: Valid and rejected rows

# CELL ********************

checked = typed.withColumn("reject_reason",
    F.when(F.col("customer_id").isNull(), "customer_id missing")
     .when(F.col("qty").isNull(), "qty is not a number")
     .when(F.col("qty") <= 0, "qty must be positive")
     .when(F.col("order_date").isNull(), "bad date"))

rejected = checked.filter("reject_reason IS NOT NULL")
sales = (checked.filter("reject_reason IS NULL").drop("reject_reason")
         .withColumn("amount", F.col("qty") * F.col("price")))

(rejected.select("order_id", "customer_id", "qty", "reject_reason")
    .orderBy("order_id").show(truncate=False))
print("Valid:", sales.count(), "| Rejected:", rejected.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 4.1: Orphan rows

# CELL ********************

orphans = sales.join(customers, "customer_id", "left_anti")
orphans.select("order_id", "customer_id", "product", "amount").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 4.2: Revenue by city

# CELL ********************

enriched = sales.join(customers, "customer_id", "inner")

(enriched.groupBy("city")
    .agg(F.count("*").alias("orders"),
         F.sum("amount").alias("revenue"),
         F.round(F.avg("amount"), 2).alias("avg_order"))
    .filter("revenue > 5000")
    .orderBy(F.desc("revenue"))
    .show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 4.3: Window function

# CELL ********************

w = Window.partitionBy("customer_id").orderBy(F.desc("amount"))

(enriched.withColumn("rank", F.row_number().over(w))
    .filter("rank = 1")
    .select("customer_id", "name", "order_id", "product", "amount")
    .orderBy("customer_id")
    .show())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 5.1: Sample readings

# CELL ********************

rows = [
 ("S1", "2026-12-14 10:00:00", 70.0, "2026-12-14 10:00:05"),
 ("S1", "2026-12-14 10:10:00", None, "2026-12-14 10:10:05"),   # missing value
 ("S1", "2026-12-14 10:20:00", 72.0, "2026-12-14 10:20:05"),
 ("S1", "2026-12-14 10:20:00", 72.5, "2026-12-14 10:25:00"),   # same key, corrected value
 ("S1", "2026-12-14 10:30:00", 73.0, "2026-12-14 14:45:00"),   # 4 hours late
 ("S2", "2026-12-14 10:00:00", 65.0, "2026-12-14 10:00:04"),
 ("S2", "2026-12-14 10:00:00", 65.0, "2026-12-14 10:00:04"),   # exact duplicate
 ("S2", "2026-12-14 10:10:00", 66.0, "2026-12-14 10:10:04")]

readings = (spark.createDataFrame(rows, ["device_id", "event_time", "temp", "received_at"])
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn("received_at", F.to_timestamp("received_at")))
print("Rows:", readings.count())
print("After dropDuplicates():", readings.dropDuplicates().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 5.2: Keep the latest row per key

# CELL ********************

w = Window.partitionBy("device_id", "event_time").orderBy(F.desc("received_at"))

deduped = (readings.withColumn("rn", F.row_number().over(w))
    .filter("rn = 1").drop("rn"))
deduped.orderBy("device_id", "event_time").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 5.3: Fill missing values and flag late rows

# CELL ********************

prev = (Window.partitionBy("device_id").orderBy("event_time")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow))

handled = (deduped
    .withColumn("temp_imputed", F.col("temp").isNull())
    .withColumn("temp", F.last("temp", ignorenulls=True).over(prev))
    .withColumn("delay_min", F.round(
        (F.col("received_at").cast("long") - F.col("event_time").cast("long")) / 60, 0).cast("int"))
    .withColumn("is_late", F.col("delay_min") > 60))

(handled.select("device_id", "event_time", "temp", "temp_imputed", "delay_min", "is_late")
    .orderBy("device_id", "event_time").show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 6.1: Create small files

# CELL ********************

# keep Fabric from combining files while we show the problem
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "false")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")

(sales.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("order_date")
    .saveAsTable("demo_sales"))

for i in range(6):
    sales.limit(1).write.format("delta").mode("append").saveAsTable("demo_sales")

(spark.sql("DESCRIBE DETAIL demo_sales")
    .select("numFiles", "sizeInBytes", "partitionColumns").show(truncate=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 6.2: OPTIMIZE

# CELL ********************

spark.sql("OPTIMIZE demo_sales VORDER").show(truncate=False)
spark.sql("DESCRIBE DETAIL demo_sales").select("numFiles", "sizeInBytes").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 6.3: V-Order as a table property

# CELL ********************

spark.sql("""
    ALTER TABLE demo_sales
    SET TBLPROPERTIES ("delta.parquet.vorder.enabled" = "true")
""")
spark.sql("SHOW TBLPROPERTIES demo_sales").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 7.1: The append is blocked

# CELL ********************

(spark.createDataFrame([("S1", 70.0), ("S2", 65.0)], ["device_id", "temp"])
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("demo_schema"))

new_rows = spark.createDataFrame([("S3", 68.0, "fw-2.1")], ["device_id", "temp", "fw_version"])

try:
    new_rows.write.format("delta").mode("append").saveAsTable("demo_schema")
except Exception as e:
    print("Append blocked:", type(e).__name__)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 7.2: Accept the new column

# CELL ********************

(new_rows.write.format("delta").mode("append")
    .option("mergeSchema", "true")
    .saveAsTable("demo_schema"))

spark.table("demo_schema").orderBy("device_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
