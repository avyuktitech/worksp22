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

# PURPOSE: Check which Spark version and settings this session uses.

# 3.5.x = Fabric Runtime 1.3, 4.1.x = Runtime 2.0
print("Spark version :", spark.version)
# SET reads a setting. false or <undefined> means V-Order is off
print("V-Order       :", spark.sql("SET spark.sql.parquet.vorder.default").first()["value"])
# true = a wrong cast raises an error, false = it returns NULL
print("ANSI mode     :", spark.conf.get("spark.sql.ansi.enabled"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.1: Create the raw files

# CELL ********************

# PURPOSE: Create two small CSV files with problems added on purpose.

# Customer file: extra spaces, mixed capitals, one missing city
customers_csv = """customer_id,name,city,segment
C01, asha rao ,bengaluru,Retail
C02,Ravi Kumar,CHENNAI,Retail
C03,meena s,Mumbai ,Corporate
C04,John D,,Corporate
C05,Fatima Ali,Hyderabad,Retail
"""
# Sales file: duplicate, bad quantity, missing price, different date format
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
# Write the text into the lakehouse Files area. True = overwrite if it exists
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

# PURPOSE: Read the CSV files into DataFrames and look at the structure and rows.

# F = column functions, Window = calculations across related rows
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# header=True uses the first line as column names. Every column is read as text
raw_sales = spark.read.option("header", True).csv("Files/day4/raw/sales.csv")
raw_customers = spark.read.option("header", True).csv("Files/day4/raw/customers.csv")

# Show column names and types
raw_sales.printSchema()
# Show the rows. truncate=False prints the full text
raw_sales.show(truncate=False)
# count() is an action, so Spark runs a job
print("Rows:", raw_sales.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.3: select, filter, withColumn

# CELL ********************

# PURPOSE: Convert types, calculate an amount and keep only large orders.

typed_demo = (raw_sales
    # try_cast returns NULL for bad text such as "two", instead of an error
    .withColumn("qty", F.expr("try_cast(qty AS INT)"))
    .withColumn("price", F.expr("try_cast(price AS DOUBLE)"))
    # New column = quantity x price
    .withColumn("amount", F.col("qty") * F.col("price")))

big_orders = (typed_demo
    # Keep only the columns we need
    .select("order_id", "product", "qty", "amount")
    # Keep only orders above 20,000
    .filter(F.col("amount") > 20000))

# Nothing has run until now. show() is the action that starts the job
big_orders.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 2.4: The same query in SQL

# CELL ********************

# PURPOSE: Run the same question in Spark SQL to show that both give the same result.

# Give the DataFrame a name that SQL can use. Nothing is saved to disk
typed_demo.createOrReplaceTempView("v_sales")
# spark.sql returns a DataFrame, so show() works as before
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

# PURPOSE: Standardise customer names and cities.

customers = (raw_customers
    # trim removes spaces at both ends, initcap makes "asha rao" into "Asha Rao"
    .withColumn("name", F.initcap(F.trim("name")))
    # coalesce takes the first value that is not NULL, so a missing city becomes "Unknown"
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

# PURPOSE: Clean the sales: remove duplicates, fix types and dates, fill missing prices.

# Small reference table with the list price of each product
products = spark.createDataFrame(
    [("Laptop", "Computers", 55000.0), ("Monitor", "Computers", 12000.0),
     ("Mouse", "Accessories", 700.0), ("Keyboard", "Accessories", 1500.0)],
    ["product", "category", "list_price"])

typed = (raw_sales
    # Remove rows that are identical in every column (O1003)
    .dropDuplicates()
    # Safe conversion: bad values become NULL
    .withColumn("qty", F.expr("try_cast(qty AS INT)"))
    .withColumn("price", F.expr("try_cast(price AS DOUBLE)"))
    # Try the first date format, and if it fails try the second one
    .withColumn("order_date", F.to_date(F.coalesce(
        F.expr("try_to_timestamp(order_date, 'yyyy-MM-dd')"),
        F.expr("try_to_timestamp(order_date, 'dd/MM/yyyy')"))))
    # broadcast sends the small table to every executor, so there is no shuffle
    .join(F.broadcast(products), "product", "left")
    # Flag the rows where the price was missing, before we fill it
    .withColumn("price_filled", F.col("price").isNull())
    # Use the sale price, or the list price when it is missing
    .withColumn("price", F.coalesce("price", "list_price"))
    .drop("list_price"))

# Sort only for display
typed.orderBy("order_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 3.3: Valid and rejected rows

# CELL ********************

# PURPOSE: Split the data into valid and rejected rows, and keep the reason.

# when() is tested from top to bottom. The first match gives the reason
checked = typed.withColumn("reject_reason",
    F.when(F.col("customer_id").isNull(), "customer_id missing")
     .when(F.col("qty").isNull(), "qty is not a number")
     .when(F.col("qty") <= 0, "qty must be positive")
     .when(F.col("order_date").isNull(), "bad date"))

# A reason means the row failed a check
rejected = checked.filter("reject_reason IS NOT NULL")
# No reason means the row is valid, so calculate the amount
sales = (checked.filter("reject_reason IS NULL").drop("reject_reason")
         .withColumn("amount", F.col("qty") * F.col("price")))

(rejected.select("order_id", "customer_id", "qty", "reject_reason")
    .orderBy("order_id").show(truncate=False))
# Valid + rejected must equal the rows after de-duplication
print("Valid:", sales.count(), "| Rejected:", rejected.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 4.1: Orphan rows

# CELL ********************

# PURPOSE: Find sales whose customer does not exist in the customer file.

# left_anti keeps only the left rows that have NO match on the right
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

# PURPOSE: Join sales with customers and calculate revenue per city.

# inner keeps only rows that match on both sides, so the orphan order is dropped
enriched = sales.join(customers, "customer_id", "inner")

# One result row per city
(enriched.groupBy("city")
    # Several calculations in one pass
    .agg(F.count("*").alias("orders"),
         F.sum("amount").alias("revenue"),
         F.round(F.avg("amount"), 2).alias("avg_order"))
    # Filter after the aggregation, like HAVING in SQL
    .filter("revenue > 5000")
    # Highest revenue first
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

# PURPOSE: Find the largest order of each customer.

# Make one group per customer and sort it from the largest amount
w = Window.partitionBy("customer_id").orderBy(F.desc("amount"))

# Number the rows 1, 2, 3... inside each customer
(enriched.withColumn("rank", F.row_number().over(w))
    # Keep only the first row of each customer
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

# PURPOSE: Create eight sensor readings with a duplicate, a missing value and a late row.

# Columns: device, event time, temperature, time received
rows = [
 ("S1", "2026-12-14 10:00:00", 70.0, "2026-12-14 10:00:05"),
 ("S1", "2026-12-14 10:10:00", None, "2026-12-14 10:10:05"),   # missing value
 ("S1", "2026-12-14 10:20:00", 72.0, "2026-12-14 10:20:05"),
 ("S1", "2026-12-14 10:20:00", 72.5, "2026-12-14 10:25:00"),   # same key, corrected value
 ("S1", "2026-12-14 10:30:00", 73.0, "2026-12-14 14:45:00"),   # 4 hours late
 ("S2", "2026-12-14 10:00:00", 65.0, "2026-12-14 10:00:04"),
 ("S2", "2026-12-14 10:00:00", 65.0, "2026-12-14 10:00:04"),   # exact duplicate
 ("S2", "2026-12-14 10:10:00", 66.0, "2026-12-14 10:10:04")]

# Convert the two text columns to real timestamps
readings = (spark.createDataFrame(rows, ["device_id", "event_time", "temp", "received_at"])
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn("received_at", F.to_timestamp("received_at")))
print("Rows:", readings.count())
# Removes only exact copies, so just one row goes
print("After dropDuplicates():", readings.dropDuplicates().count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 5.2: Keep the latest row per key

# CELL ********************

# PURPOSE: Remove duplicates by business key and keep the latest version.

# Same device and event time = same reading. The latest received row comes first
w = Window.partitionBy("device_id", "event_time").orderBy(F.desc("received_at"))

# Keep row number 1 and drop the helper column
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

# PURPOSE: Fill missing temperatures and mark readings that arrived late.

# Window: all earlier rows of the same device up to the current row
prev = (Window.partitionBy("device_id").orderBy("event_time")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow))

handled = (deduped
    # Remember which values were missing before we fill them
    .withColumn("temp_imputed", F.col("temp").isNull())
    # Forward fill: take the last known temperature
    .withColumn("temp", F.last("temp", ignorenulls=True).over(prev))
    # Delay = received time - event time. cast("long") gives seconds
    .withColumn("delay_min", F.round(
        (F.col("received_at").cast("long") - F.col("event_time").cast("long")) / 60, 0).cast("int"))
    # Business rule: more than 60 minutes is late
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

# PURPOSE: Save a partitioned Delta table, then create many small files on purpose.

# keep Fabric from combining files while we show the problem
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "false")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")

# Save as a Delta table with one folder per order_date
(sales.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("order_date")
    .saveAsTable("demo_sales"))

# Every append writes at least one new small file
for i in range(6):
    sales.limit(1).write.format("delta").mode("append").saveAsTable("demo_sales")

# DESCRIBE DETAIL shows the number of files and the table size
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

# PURPOSE: Combine the small files into larger ones.

# VORDER also rewrites the files in the Microsoft read-optimised layout
spark.sql("OPTIMIZE demo_sales VORDER").show(truncate=False)
# Compare numFiles with the previous cell
spark.sql("DESCRIBE DETAIL demo_sales").select("numFiles", "sizeInBytes").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 6.3: V-Order as a table property

# CELL ********************

# PURPOSE: Turn on V-Order for this table, for all future writes.

# The setting is stored with the table, so every session uses it
spark.sql("""
    ALTER TABLE demo_sales
    SET TBLPROPERTIES ("delta.parquet.vorder.enabled" = "true")
""")
# Check that the property was saved
spark.sql("SHOW TBLPROPERTIES demo_sales").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Demo 7.1: The append is blocked

# CELL ********************

# PURPOSE: Show schema enforcement: Delta refuses a column it does not know.

# Create a table with two columns
(spark.createDataFrame([("S1", 70.0), ("S2", 65.0)], ["device_id", "temp"])
    .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("demo_schema"))

# The new row has a third column, fw_version
new_rows = spark.createDataFrame([("S3", 68.0, "fw-2.1")], ["device_id", "temp", "fw_version"])

# try / except lets the notebook continue after the expected error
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

# PURPOSE: Accept the new column on purpose.

(new_rows.write.format("delta").mode("append")
    # mergeSchema adds new columns to the table. Old rows show NULL
    .option("mergeSchema", "true")
    .saveAsTable("demo_schema"))

# Read the table again to see the new column
spark.table("demo_schema").orderBy("device_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
