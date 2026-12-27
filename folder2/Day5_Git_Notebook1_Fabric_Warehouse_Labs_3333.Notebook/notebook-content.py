# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "",
# META       "default_lakehouse_workspace_id": "",
# META       "known_lakehouses": []
# META     },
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

# MARKDOWN ********************

# # Day 5 · Notebook 1 — Fabric Data Warehouse: Labs 1–3
# **DP-700 · Module 5: Data Engineering Using SQL** · Demo + hands-on notebook (about 2.25 h of the 4 h day)
# 
# | Part | Maps to | Time |
# |---|---|---|
# | A. SQL analytics endpoint and warehouse architecture | Session 1 | 0.75 h |
# | B. Fact/dimension design, star vs snowflake, views, procedures, query optimisation | Session 2 | 0.75 h |
# | C. Labs 1–3 (this notebook runs them end to end) | Session 3 | 1.5 h |
# 
# ### What you will build
# `DW_Sales` warehouse → `DimDate`, `DimCustomer`, `DimProduct`, `FactSales` (star schema) → loaded with `INSERT…SELECT` and `CTAS` → views and stored procedures → query tuning with statistics and query insights.
# 
# ### How to run this notebook
# 1. In your Fabric workspace create a **Warehouse** named `DW_Sales` (Lab 1 shows the clicks).
# 2. Import this `.ipynb` (**Workspace → Import → Notebook**) and open it as a **Python** notebook (not PySpark).
# 3. Every code cell starts with `%%tsql -artifact DW_Sales -type Warehouse`. If your warehouse has another name, use find/replace on `DW_Sales`.
# 4. Run cells top to bottom. Each cell has comments explaining *why*, not only *what*.
# 
# > **Rule of thumb used here:** `CREATE VIEW` and `CREATE PROCEDURE` must be the **only statement in their batch**, so each lives in its own cell. If you prefer, paste any cell (without the `%%tsql` line) into the warehouse's **SQL query editor** — it works the same way. A T-SQL notebook also works.
# 
# > **Naming note:** Fabric Warehouse supports `varchar` (UTF-8 collation handles Unicode), `decimal`, `int`, `bigint`, `date`, `datetime2(≤6)`, `bit`. It does **not** support `nvarchar`, `money`, or `datetime`. Primary/foreign keys are allowed only as `NOT ENFORCED` (metadata for the optimiser and BI tools).


# CELL ********************

#### Comment

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

#### Comment22222222222222

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ---
# # Part A · Session 1 — SQL analytics endpoint and warehouse architecture
# 
# ### Two ways to run T-SQL in Fabric
# | | **SQL analytics endpoint** (Lakehouse) | **Data Warehouse** |
# |---|---|---|
# | Created | Automatically with every Lakehouse | You create it as an item |
# | Storage | Delta tables written by Spark/pipelines | Delta/Parquet in OneLake, managed by the warehouse engine |
# | T-SQL | **Read-only** (`SELECT`, views, functions) | **Full read/write** (`INSERT`, `UPDATE`, `DELETE`, `CTAS`, procedures, transactions) |
# | Best for | Querying Lakehouse tables with SQL, BI over Gold/Silver | Dimensional models, T-SQL ETL, multi-table transactions |
# | Cross-item queries | Yes (3-part names within a workspace) | Yes (3-part names within a workspace) |
# 
# ### Architecture in one picture
# ```
#  Sources ──► Pipelines / Dataflows / Notebooks ──► OneLake (Delta + Parquet, one copy)
#                                                    ├── Lakehouse  ──► SQL analytics endpoint (read-only T-SQL)
#                                                    └── Warehouse  ──► T-SQL engine (read + write, transactions)
#                                                                    └──► Semantic model (Direct Lake) ──► Power BI
# ```
# Key talking points: **compute and storage are separated**, data is stored as open **Delta/Parquet** in OneLake, and the warehouse engine is a distributed, multi-node SQL engine (no distribution keys or indexes to manage).


# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC 
# MAGIC SELECT * FROM dbo.DimDate;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import pyarrow as pa

conn = notebookutils.data.connect_to_artifact("DW_Sales", "a33981ec-faeb-4089-9386-d4618c761c45", "Warehouse")
sql = """
SELECT TOP (100) [CustomerKey],
			[CustomerID],
			[CustomerName],
			[City],
			[Region],
			[Segment]
FROM [DW_Sales].[dbo].[DimCustomer]
"""
cursor = conn.execute(sql)
columns = [column[0] for column in cursor.description]
data = cursor.fetchall()
columnar_data = list(zip(*data))
if len(columnar_data) > 0:
	arrow_table = pa.Table.from_arrays([pa.array(col) for col in columnar_data], columns)
	display(arrow_table.to_pandas())
else:
	print('empty table')


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Demo A2: list the objects in the warehouse through the standard catalog views.
# MAGIC -- A new warehouse is empty (apart from system schemas), so this will fill up as we build.
# MAGIC SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE
# MAGIC FROM INFORMATION_SCHEMA.TABLES
# MAGIC ORDER BY TABLE_SCHEMA, TABLE_NAME;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# ### Optional demo A3 — query a Lakehouse through its SQL analytics endpoint
# Only run this if you have a Lakehouse (for example the Day 3 `lh_silver`). Replace the names with yours.
# 
# ```sql
# %%tsql -artifact lh_silver -type Lakehouse
# -- The endpoint exposes Delta tables as SQL tables. This is a READ-ONLY surface.
# SELECT TOP 10 * FROM dbo.silver_product;
# 
# -- An INSERT/UPDATE/DELETE here fails with "not supported on the SQL analytics endpoint".
# -- Writes to Lakehouse tables go through Spark, pipelines or dataflows.
# ```
# 
# **Cross-database query from the warehouse** (same workspace, three-part name):
# ```sql
# SELECT TOP 10 * FROM lh_silver.dbo.silver_product;
# ```
# Discussion question: *when would you copy this data into the warehouse versus just query it in place?* (answer: when you need transactions, T-SQL updates, or a conformed dimensional model).

# MARKDOWN ********************

# ---
# # Lab 1 · Create a Fabric Data Warehouse
# 
# **Portal steps (do these first):**
# 1. Open your workspace (for example `Ajay-worksace-1`).
# 2. **+ New item → Warehouse** (search "warehouse").
# 3. Name it `DW_Sales` → **Create**. It opens on the **SQL query editor** with an empty `dbo` schema.
# 4. Point out the three views in the bottom bar: **Data**, **Query**, **Model**.
# 
# Now create two schemas: `stg` (staging area, raw landing data) and use the built-in `dbo` for the star schema. Separating staging from the model is a standard warehouse pattern: loaders write to `stg`, reports read `dbo`.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Staging schema: tables here hold data exactly as received, before conforming it into dimensions/facts.
# MAGIC -- If you re-run the notebook, this statement errors with "already exists" - that is safe to ignore.
# MAGIC CREATE SCHEMA stg;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Verify the schemas exist.
# MAGIC SELECT name AS schema_name FROM sys.schemas
# MAGIC WHERE name IN ('dbo', 'stg');

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# ---
# # Part B · Session 2 — Design before you code
# 
# ### Fact and dimension tables
# | Table type | Contains | Example here | Typical keys |
# |---|---|---|---|
# | **Fact** | Measurable events at a stated **grain** | `FactSales` — one row per order line | Foreign keys to dimensions + numeric measures |
# | **Dimension** | Descriptive context used to filter/group | `DimCustomer`, `DimProduct`, `DimDate` | A **surrogate key** (integer, warehouse-generated) + the **business key** from the source |
# 
# **Always write the grain first:** *"one row in FactSales = one product line on one sales order."* Every design decision follows from it.
# 
# ### Star vs snowflake
# | | **Star** | **Snowflake** |
# |---|---|---|
# | Dimensions | Denormalised, one table per dimension | Normalised into sub-tables (Product → Category) |
# | Joins in queries | Fewer | More |
# | Storage | Slightly more redundancy | Less redundancy |
# | Fabric guidance | **Default choice** — simpler for BI and for Direct Lake | Use only when a hierarchy is shared or very large |
# 
# We build the star first, then derive a snowflaked `DimCategory` with `CTAS` to compare the query shapes.
# 
# ### Constraints in Fabric Warehouse
# `PRIMARY KEY` / `UNIQUE` / `FOREIGN KEY` are **metadata only** (`NOT ENFORCED`, and primary/unique must be `NONCLUSTERED`). The engine does **not** check them, so *your load code* must guarantee uniqueness and referential integrity. We will add validation queries for that.


# MARKDOWN ********************

# ---
# # Lab 2 · Implement fact and dimension tables
# `FactSales`, `DimCustomer`, `DimProduct`, `DimDate`.
# 
# **Step 2.0 — reset** (makes the lab re-runnable). Drop facts before dimensions.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Reset cell: safe to run any time. DROP ... IF EXISTS ignores missing objects.
# MAGIC -- Order matters: the fact table holds the foreign keys, so it goes first.
# MAGIC DROP TABLE IF EXISTS dbo.FactSales;
# MAGIC DROP TABLE IF EXISTS dbo.SalesSummary;
# MAGIC DROP TABLE IF EXISTS dbo.DimCategory;
# MAGIC DROP TABLE IF EXISTS dbo.DimProduct;
# MAGIC DROP TABLE IF EXISTS dbo.DimCustomer;
# MAGIC DROP TABLE IF EXISTS dbo.DimDate;
# MAGIC DROP TABLE IF EXISTS stg.SalesOrders;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# **Step 2.1 — Date dimension.** Every warehouse has one. The key is an integer `yyyymmdd` (the classic *smart key*): readable and cheap to join and filter.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE dbo.DimDate
# MAGIC (
# MAGIC     DateKey        int          NOT NULL,   -- 20250131 style key, used by the fact table
# MAGIC     FullDate       date         NOT NULL,
# MAGIC     DayOfMonth     smallint     NOT NULL,
# MAGIC     MonthNumber    smallint     NOT NULL,
# MAGIC     MonthName      varchar(20)  NOT NULL,
# MAGIC     QuarterNumber  smallint     NOT NULL,
# MAGIC     YearNumber     smallint     NOT NULL,
# MAGIC     DayName        varchar(20)  NOT NULL,
# MAGIC     IsWeekend      bit          NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Primary keys in Fabric Warehouse must be NONCLUSTERED and NOT ENFORCED.
# MAGIC -- They document the model and help the optimiser; they do not block duplicates.
# MAGIC ALTER TABLE dbo.DimDate
# MAGIC ADD CONSTRAINT PK_DimDate PRIMARY KEY NONCLUSTERED (DateKey) NOT ENFORCED;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Populate 730 days starting 2025-01-01.
# MAGIC -- Recursive CTEs are not available, so we build a numbers table by cross joining a 0-9 digit list four times
# MAGIC -- (10 x 10 x 10 x 10 = 10,000 numbers), then keep the first 730.
# MAGIC INSERT INTO dbo.DimDate
# MAGIC     (DateKey, FullDate, DayOfMonth, MonthNumber, MonthName, QuarterNumber, YearNumber, DayName, IsWeekend)
# MAGIC SELECT
# MAGIC     YEAR(x.d) * 10000 + MONTH(x.d) * 100 + DAY(x.d)       AS DateKey,
# MAGIC     x.d                                                    AS FullDate,
# MAGIC     DAY(x.d)                                               AS DayOfMonth,
# MAGIC     MONTH(x.d)                                             AS MonthNumber,
# MAGIC     CAST(DATENAME(month, x.d)   AS varchar(20))            AS MonthName,
# MAGIC     DATEPART(quarter, x.d)                                 AS QuarterNumber,
# MAGIC     YEAR(x.d)                                              AS YearNumber,
# MAGIC     CAST(DATENAME(weekday, x.d) AS varchar(20))            AS DayName,
# MAGIC     CASE WHEN DATENAME(weekday, x.d) IN ('Saturday', 'Sunday') THEN 1 ELSE 0 END AS IsWeekend
# MAGIC FROM (
# MAGIC     SELECT DATEADD(day, n.n, CAST('2025-01-01' AS date)) AS d
# MAGIC     FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC     WHERE n.n < 730
# MAGIC ) AS x;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# **Step 2.2 — Customer and product dimensions.** Surrogate key (`CustomerKey`) + business key (`CustomerCode`). The business key links back to the source system; the surrogate key is what facts reference.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE dbo.DimCustomer
# MAGIC (
# MAGIC     CustomerKey   int           NOT NULL,   -- surrogate key (warehouse-owned)
# MAGIC     CustomerCode  varchar(10)   NOT NULL,   -- business key from the source system
# MAGIC     CustomerName  varchar(100)  NOT NULL,
# MAGIC     City          varchar(50)   NOT NULL,
# MAGIC     Country       varchar(50)   NOT NULL,
# MAGIC     Segment       varchar(20)   NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE dbo.DimProduct
# MAGIC (
# MAGIC     ProductKey    int            NOT NULL,
# MAGIC     ProductCode   varchar(10)    NOT NULL,
# MAGIC     ProductName   varchar(100)   NOT NULL,
# MAGIC     Category      varchar(50)    NOT NULL,   -- kept INSIDE the dimension = star schema (denormalised)
# MAGIC     UnitPrice     decimal(10,2)  NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC ALTER TABLE dbo.DimCustomer ADD CONSTRAINT PK_DimCustomer PRIMARY KEY NONCLUSTERED (CustomerKey) NOT ENFORCED;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC ALTER TABLE dbo.DimProduct ADD CONSTRAINT PK_DimProduct PRIMARY KEY NONCLUSTERED (ProductKey) NOT ENFORCED;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Small reference data, so a multi-row VALUES insert is fine here.
# MAGIC -- For real data volumes use COPY INTO or INSERT...SELECT instead (see below): many tiny inserts create many tiny files.
# MAGIC INSERT INTO dbo.DimCustomer (CustomerKey, CustomerCode, CustomerName, City, Country, Segment) VALUES
# MAGIC (1, 'C001', 'Asha Rao',        'Bengaluru', 'India',     'Consumer'),
# MAGIC (2, 'C002', 'Vikram Shah',     'Mumbai',    'India',     'Corporate'),
# MAGIC (3, 'C003', 'Meera Nair',      'Chennai',   'India',     'Consumer'),
# MAGIC (4, 'C004', 'Rohan Das',       'Kolkata',   'India',     'Small Business'),
# MAGIC (5, 'C005', 'Sana Khan',       'Hyderabad', 'India',     'Corporate'),
# MAGIC (6, 'C006', 'Arjun Iyer',      'Pune',      'India',     'Consumer'),
# MAGIC (7, 'C007', 'Lena Fischer',    'Berlin',    'Germany',   'Corporate'),
# MAGIC (8, 'C008', 'Tom Walker',      'Austin',    'USA',       'Small Business');

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC INSERT INTO dbo.DimProduct (ProductKey, ProductCode, ProductName, Category, UnitPrice) VALUES
# MAGIC (1, 'P001', 'Laptop 14"',        'Electronics', 65000.00),
# MAGIC (2, 'P002', 'Wireless Mouse',    'Accessories',   900.00),
# MAGIC (3, 'P003', 'Mechanical Keyboard','Accessories', 3500.00),
# MAGIC (4, 'P004', 'Monitor 27"',       'Electronics', 18000.00),
# MAGIC (5, 'P005', 'Standing Desk',     'Furniture',   25000.00),
# MAGIC (6, 'P006', 'Ergonomic Chair',   'Furniture',   14000.00);

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# **Step 2.3 — Staging table and the fact table.**
# `stg.SalesOrders` stands in for raw data arriving from a source (a CSV in the Lakehouse or ADLS). It carries **business keys** (`CustomerCode`, `ProductCode`). The load swaps them for **surrogate keys**.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE stg.SalesOrders
# MAGIC (
# MAGIC     OrderID       int            NOT NULL,
# MAGIC     OrderDate     date           NOT NULL,
# MAGIC     CustomerCode  varchar(10)    NOT NULL,
# MAGIC     ProductCode   varchar(10)    NOT NULL,
# MAGIC     Quantity      int            NOT NULL,
# MAGIC     DiscountPct   decimal(5,2)   NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Generate 1,500 deterministic sample orders (same result every run, so the answer key stays valid).
# MAGIC --   customer = C001..C008 cycling, product = P001..P006 cycling, quantity 1..5, discount 0/5/10/15 %
# MAGIC INSERT INTO stg.SalesOrders (OrderID, OrderDate, CustomerCode, ProductCode, Quantity, DiscountPct)
# MAGIC SELECT
# MAGIC     n.n + 1,
# MAGIC     DATEADD(day, n.n % 365, CAST('2025-01-01' AS date)),
# MAGIC     'C00' + CAST(n.n % 8 + 1 AS varchar(1)),
# MAGIC     'P00' + CAST(n.n % 6 + 1 AS varchar(1)),
# MAGIC     (n.n % 5) + 1,
# MAGIC     CAST((n.n % 4) * 0.05 AS decimal(5,2))
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 1500;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- GRAIN: one row per order line. Measures: Quantity, UnitPrice, DiscountPct, SalesAmount.
# MAGIC CREATE TABLE dbo.FactSales
# MAGIC (
# MAGIC     OrderID      int            NOT NULL,   -- degenerate dimension (no dimension table needed)
# MAGIC     DateKey      int            NOT NULL,   -- -> DimDate
# MAGIC     CustomerKey  int            NOT NULL,   -- -> DimCustomer
# MAGIC     ProductKey   int            NOT NULL,   -- -> DimProduct
# MAGIC     Quantity     int            NOT NULL,
# MAGIC     UnitPrice    decimal(10,2)  NOT NULL,
# MAGIC     DiscountPct  decimal(5,2)   NOT NULL,
# MAGIC     SalesAmount  decimal(12,2)  NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Foreign keys: NOT ENFORCED, so they describe the star shape (used by the Model view and semantic models)
# MAGIC -- but do not validate data. Our load procedure and validation queries must do that.
# MAGIC ALTER TABLE dbo.FactSales ADD CONSTRAINT FK_FactSales_Date     FOREIGN KEY (DateKey)     REFERENCES dbo.DimDate (DateKey)         NOT ENFORCED;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC ALTER TABLE dbo.FactSales ADD CONSTRAINT FK_FactSales_Customer FOREIGN KEY (CustomerKey) REFERENCES dbo.DimCustomer (CustomerKey) NOT ENFORCED;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC ALTER TABLE dbo.FactSales ADD CONSTRAINT FK_FactSales_Product  FOREIGN KEY (ProductKey)  REFERENCES dbo.DimProduct (ProductKey)   NOT ENFORCED;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# **Step 2.4 — Load the fact table with `INSERT … SELECT`.** This is the core ELT pattern: *set-based* SQL that looks up surrogate keys by joining staging to the dimensions. Set-based loads write a few large files instead of many small ones.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC INSERT INTO dbo.FactSales (OrderID, DateKey, CustomerKey, ProductKey, Quantity, UnitPrice, DiscountPct, SalesAmount)
# MAGIC SELECT
# MAGIC     s.OrderID,
# MAGIC     d.DateKey,                         -- surrogate key lookups via business keys
# MAGIC     c.CustomerKey,
# MAGIC     p.ProductKey,
# MAGIC     s.Quantity,
# MAGIC     p.UnitPrice,                       -- price captured at load time (historical price stays stable)
# MAGIC     s.DiscountPct,
# MAGIC     CAST(s.Quantity * p.UnitPrice * (1 - s.DiscountPct) AS decimal(12,2)) AS SalesAmount
# MAGIC FROM stg.SalesOrders AS s
# MAGIC JOIN dbo.DimDate     AS d ON d.FullDate     = s.OrderDate
# MAGIC JOIN dbo.DimCustomer AS c ON c.CustomerCode = s.CustomerCode
# MAGIC JOIN dbo.DimProduct  AS p ON p.ProductCode  = s.ProductCode;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Validation 1: row counts. Expected (answer key): DimDate 730, DimCustomer 8, DimProduct 6, stg 1500, FactSales 1500.
# MAGIC -- If FactSales < stg, an inner join dropped rows = a missing dimension member.
# MAGIC SELECT 'DimDate'     AS table_name, COUNT(*) AS row_count FROM dbo.DimDate
# MAGIC UNION ALL SELECT 'DimCustomer',  COUNT(*) FROM dbo.DimCustomer
# MAGIC UNION ALL SELECT 'DimProduct',   COUNT(*) FROM dbo.DimProduct
# MAGIC UNION ALL SELECT 'stg.SalesOrders', COUNT(*) FROM stg.SalesOrders
# MAGIC UNION ALL SELECT 'FactSales',    COUNT(*) FROM dbo.FactSales;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Validation 2: referential integrity by hand (because FKs are NOT ENFORCED). Expect 0 for each.
# MAGIC SELECT
# MAGIC     SUM(CASE WHEN d.DateKey     IS NULL THEN 1 ELSE 0 END) AS orphan_dates,
# MAGIC     SUM(CASE WHEN c.CustomerKey IS NULL THEN 1 ELSE 0 END) AS orphan_customers,
# MAGIC     SUM(CASE WHEN p.ProductKey  IS NULL THEN 1 ELSE 0 END) AS orphan_products
# MAGIC FROM dbo.FactSales AS f
# MAGIC LEFT JOIN dbo.DimDate     AS d ON d.DateKey     = f.DateKey
# MAGIC LEFT JOIN dbo.DimCustomer AS c ON c.CustomerKey = f.CustomerKey
# MAGIC LEFT JOIN dbo.DimProduct  AS p ON p.ProductKey  = f.ProductKey;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# **Step 2.5 — First star query.** Fact in the middle, dimensions around it. Notice how readable the SQL is: *measures from the fact, labels from the dimensions*.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT
# MAGIC     d.YearNumber,
# MAGIC     d.QuarterNumber,
# MAGIC     p.Category,
# MAGIC     COUNT(*)            AS order_lines,
# MAGIC     SUM(f.Quantity)     AS units_sold,
# MAGIC     SUM(f.SalesAmount)  AS total_sales
# MAGIC FROM dbo.FactSales   AS f
# MAGIC JOIN dbo.DimDate     AS d ON d.DateKey    = f.DateKey
# MAGIC JOIN dbo.DimProduct  AS p ON p.ProductKey = f.ProductKey
# MAGIC GROUP BY d.YearNumber, d.QuarterNumber, p.Category
# MAGIC ORDER BY d.YearNumber, d.QuarterNumber, p.Category;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# **Step 2.6 — Snowflake variant with `CTAS`.** `CREATE TABLE … AS SELECT` creates **and** fills a table in one parallel statement — the fastest way to build derived tables in a warehouse. Here we split `Category` out of `DimProduct` into its own table to *see* the snowflake shape.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- CTAS: the new table's columns and types come from the SELECT.
# MAGIC -- ROW_NUMBER() generates the surrogate key for the new dimension.
# MAGIC CREATE TABLE dbo.DimCategory
# MAGIC AS
# MAGIC SELECT
# MAGIC     CAST(ROW_NUMBER() OVER (ORDER BY c.Category) AS int) AS CategoryKey,
# MAGIC     c.Category                                          AS CategoryName
# MAGIC FROM (SELECT DISTINCT Category FROM dbo.DimProduct) AS c;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Same business question as the star query, snowflake shape: one extra join (Product -> Category).
# MAGIC -- Result is identical; the cost is query complexity (and, at scale, an extra join).
# MAGIC SELECT
# MAGIC     cat.CategoryName,
# MAGIC     SUM(f.SalesAmount) AS total_sales
# MAGIC FROM dbo.FactSales   AS f
# MAGIC JOIN dbo.DimProduct  AS p   ON p.ProductKey   = f.ProductKey
# MAGIC JOIN dbo.DimCategory AS cat ON cat.CategoryName = p.Category   -- extra hop
# MAGIC GROUP BY cat.CategoryName
# MAGIC ORDER BY total_sales DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# ### `COPY INTO` — the bulk-load statement (talking point, optional run)
# `COPY INTO` is the high-throughput way to load files from **Azure Storage (ADLS Gen2 / Blob)** straight into a warehouse table. Run it against your own storage account.
# 
# ```sql
# COPY INTO stg.SalesOrders
# FROM 'https://<storageaccount>.dfs.core.windows.net/hospital-raw/sales/orders.csv'
# WITH (
#     FILE_TYPE  = 'CSV',
#     FIRSTROW   = 2,                       -- skip the header row
#     FIELDTERMINATOR = ',',
#     -- Pick ONE authentication method:
#     --   (a) your Entra ID identity needs "Storage Blob Data Reader" on the account  -> no CREDENTIAL clause
#     --   (b) CREDENTIAL = (IDENTITY = 'Shared Access Signature', SECRET = '<sas-token>')
#     MAXERRORS  = 0
# );
# ```
# 
# | Statement | Use it when |
# |---|---|
# | `COPY INTO` | Loading **files** from storage into a table (fastest ingest path) |
# | `INSERT … SELECT` | Moving data **between tables** you already have in Fabric (staging → fact) |
# | `CTAS` | Creating a **new** table from a query (aggregates, snapshots, snowflake splits) |
# | Pipeline **Copy data** / Dataflow | Sources other than storage files, with a UI and orchestration |


# MARKDOWN ********************

# ---
# # Lab 3 · SQL transformations with stored procedures and views
# 
# **Views** give analysts a stable, friendly shape over the model and hide join complexity. **Stored procedures** package repeatable ETL logic with parameters, transactions and error handling.
# 
# *Remember: `CREATE OR ALTER VIEW/PROCEDURE` must be alone in its batch, so one object per cell.*

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- A flat, report-friendly view: the star joined once, so BI users never write the joins.
# MAGIC CREATE OR ALTER VIEW dbo.vw_SalesDetail
# MAGIC AS
# MAGIC SELECT
# MAGIC     f.OrderID,
# MAGIC     d.FullDate        AS OrderDate,
# MAGIC     d.YearNumber,
# MAGIC     d.MonthNumber,
# MAGIC     d.MonthName,
# MAGIC     c.CustomerName,
# MAGIC     c.Segment,
# MAGIC     c.Country,
# MAGIC     p.ProductName,
# MAGIC     p.Category,
# MAGIC     f.Quantity,
# MAGIC     f.SalesAmount
# MAGIC FROM dbo.FactSales   AS f
# MAGIC JOIN dbo.DimDate     AS d ON d.DateKey     = f.DateKey
# MAGIC JOIN dbo.DimCustomer AS c ON c.CustomerKey = f.CustomerKey
# MAGIC JOIN dbo.DimProduct  AS p ON p.ProductKey  = f.ProductKey;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- A second view builds on the first: monthly sales by category.
# MAGIC CREATE OR ALTER VIEW dbo.vw_SalesByCategoryMonth
# MAGIC AS
# MAGIC SELECT
# MAGIC     YearNumber,
# MAGIC     MonthNumber,
# MAGIC     MonthName,
# MAGIC     Category,
# MAGIC     SUM(Quantity)    AS units_sold,
# MAGIC     SUM(SalesAmount) AS total_sales
# MAGIC FROM dbo.vw_SalesDetail
# MAGIC GROUP BY YearNumber, MonthNumber, MonthName, Category;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Use the view like a table.
# MAGIC SELECT TOP 12 *
# MAGIC FROM dbo.vw_SalesByCategoryMonth
# MAGIC WHERE Category = 'Electronics'
# MAGIC ORDER BY YearNumber, MonthNumber;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# ### Stored procedure 1 — idempotent fact load
# *Idempotent* = safe to re-run. The pattern: **delete the slice, re-insert the slice, inside one transaction**. If it fails halfway, the whole thing rolls back and the fact table is never left half-loaded.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE dbo.usp_LoadFactSales
# MAGIC     @FromDate date,        -- first order date to (re)load
# MAGIC     @ToDate   date         -- last order date to (re)load
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC 
# MAGIC     -- Convert dates to the yyyymmdd keys so the DELETE filters on the fact's own column.
# MAGIC     DECLARE @FromKey int = YEAR(@FromDate) * 10000 + MONTH(@FromDate) * 100 + DAY(@FromDate);
# MAGIC     DECLARE @ToKey   int = YEAR(@ToDate)   * 10000 + MONTH(@ToDate)   * 100 + DAY(@ToDate);
# MAGIC 
# MAGIC     BEGIN TRY
# MAGIC         BEGIN TRANSACTION;
# MAGIC 
# MAGIC         -- 1) Remove the slice we are about to reload (makes the procedure re-runnable).
# MAGIC         DELETE FROM dbo.FactSales
# MAGIC         WHERE DateKey BETWEEN @FromKey AND @ToKey;
# MAGIC 
# MAGIC         -- 2) Re-insert the slice from staging, swapping business keys for surrogate keys.
# MAGIC         INSERT INTO dbo.FactSales (OrderID, DateKey, CustomerKey, ProductKey, Quantity, UnitPrice, DiscountPct, SalesAmount)
# MAGIC         SELECT s.OrderID, d.DateKey, c.CustomerKey, p.ProductKey,
# MAGIC                s.Quantity, p.UnitPrice, s.DiscountPct,
# MAGIC                CAST(s.Quantity * p.UnitPrice * (1 - s.DiscountPct) AS decimal(12,2))
# MAGIC         FROM stg.SalesOrders AS s
# MAGIC         JOIN dbo.DimDate     AS d ON d.FullDate     = s.OrderDate
# MAGIC         JOIN dbo.DimCustomer AS c ON c.CustomerCode = s.CustomerCode
# MAGIC         JOIN dbo.DimProduct  AS p ON p.ProductCode  = s.ProductCode
# MAGIC         WHERE s.OrderDate BETWEEN @FromDate AND @ToDate;
# MAGIC 
# MAGIC         COMMIT TRANSACTION;
# MAGIC     END TRY
# MAGIC     BEGIN CATCH
# MAGIC         -- Undo everything if any statement failed, then re-raise the original error to the caller.
# MAGIC         IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
# MAGIC         THROW;
# MAGIC     END CATCH
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Test: count March rows, reload March, count again. The numbers must match (idempotent!).
# MAGIC SELECT COUNT(*) AS march_rows_before FROM dbo.FactSales WHERE DateKey BETWEEN 20250301 AND 20250331;
# MAGIC 
# MAGIC EXEC dbo.usp_LoadFactSales @FromDate = '2025-03-01', @ToDate = '2025-03-31';
# MAGIC 
# MAGIC SELECT COUNT(*) AS march_rows_after  FROM dbo.FactSales WHERE DateKey BETWEEN 20250301 AND 20250331;
# MAGIC 
# MAGIC -- Whole table must still be 1500 rows: no duplicates, nothing lost.
# MAGIC SELECT COUNT(*) AS total_fact_rows FROM dbo.FactSales;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# ### Stored procedure 2 — rebuild a summary table
# A pre-aggregated table speeds up dashboards. `TRUNCATE` + `INSERT…SELECT` is a simple, fast refresh pattern for small summaries.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE dbo.SalesSummary
# MAGIC (
# MAGIC     YearNumber   smallint       NOT NULL,
# MAGIC     MonthNumber  smallint       NOT NULL,
# MAGIC     Category     varchar(50)    NOT NULL,
# MAGIC     UnitsSold    int            NOT NULL,
# MAGIC     TotalSales   decimal(18,2)  NOT NULL,
# MAGIC     RefreshedAt  datetime2(6)   NOT NULL      -- datetime2 precision is capped at 6 in Fabric Warehouse
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE dbo.usp_RefreshSalesSummary
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     BEGIN TRY
# MAGIC         BEGIN TRANSACTION;
# MAGIC 
# MAGIC         TRUNCATE TABLE dbo.SalesSummary;                 -- empty the summary
# MAGIC 
# MAGIC         INSERT INTO dbo.SalesSummary (YearNumber, MonthNumber, Category, UnitsSold, TotalSales, RefreshedAt)
# MAGIC         SELECT YearNumber, MonthNumber, Category,
# MAGIC                CAST(units_sold AS int), CAST(total_sales AS decimal(18,2)),
# MAGIC                SYSDATETIME()                              -- audit column: when was this refreshed?
# MAGIC         FROM dbo.vw_SalesByCategoryMonth;                 -- reuse the view = one definition of the logic
# MAGIC 
# MAGIC         COMMIT TRANSACTION;
# MAGIC     END TRY
# MAGIC     BEGIN CATCH
# MAGIC         IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
# MAGIC         THROW;
# MAGIC     END CATCH
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC EXEC dbo.usp_RefreshSalesSummary;
# MAGIC 
# MAGIC -- 12 months x 3 categories = 36 rows expected.
# MAGIC SELECT COUNT(*) AS summary_rows, MIN(RefreshedAt) AS refreshed_at FROM dbo.SalesSummary;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# > **Orchestration tip:** in a Data pipeline use the **Stored procedure** activity to call these (dimensions first, then facts, then summary), with the **On success** line between them. That is exactly how Day 3's Bronze → Silver → Gold notebooks were chained.

# MARKDOWN ********************

# ---
# # Part B (continued) · Query optimisation
# 
# ### How the engine helps you
# - **Statistics** drive join and aggregate plans. Fabric Warehouse creates statistics automatically as queries run; you can add or refresh them manually after a big load.
# - **Automatic data compaction and checkpointing** keep the underlying Delta files healthy — no manual `VACUUM`-style tuning.
# - **Result set caching** (a warehouse-level setting) can return repeated identical queries from cache.
# - There are **no indexes or distribution keys** to choose. Your levers are *model design*, *load patterns*, and *query shape*.
# 
# ### Practical checklist
# | Do | Avoid |
# |---|---|
# | Filter on the fact's **DateKey** with a range | Wrapping the column in a function (`WHERE YEAR(col)=2025`) |
# | Select only the columns you need | `SELECT *` over wide fact tables |
# | Use correct, narrow data types (`int`, `date`, `decimal(p,s)`) | Oversized `varchar(8000)` columns |
# | Load with `COPY INTO` / `INSERT…SELECT` / `CTAS` (set-based) | Thousands of single-row `INSERT … VALUES` (tiny files) |
# | Refresh statistics after large loads | Assuming old statistics are fine after a 10x data change |
# | Label your queries and check **Query insights** | Guessing which query is slow |


# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Create a manual statistic on the column most queries filter or join on, then refresh it.
# MAGIC -- (The engine also builds statistics automatically; this is the "after a big load" habit.)
# MAGIC CREATE STATISTICS st_FactSales_DateKey ON dbo.FactSales (DateKey);

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC UPDATE STATISTICS dbo.FactSales;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Query A: "function on the column" pattern. It works, but it hides the DateKey range from the optimiser.
# MAGIC -- OPTION (LABEL = ...) tags the query so we can find it later in Query insights.
# MAGIC SELECT SUM(f.SalesAmount) AS q1_sales
# MAGIC FROM dbo.FactSales AS f
# MAGIC JOIN dbo.DimDate   AS d ON d.DateKey = f.DateKey
# MAGIC WHERE d.YearNumber = 2025 AND d.QuarterNumber = 1
# MAGIC OPTION (LABEL = 'Day5_QueryA_dimfilter');

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Query B: same answer, filtering directly on the fact's DateKey with a range. Prefer this shape for time slices.
# MAGIC SELECT SUM(f.SalesAmount) AS q1_sales
# MAGIC FROM dbo.FactSales AS f
# MAGIC WHERE f.DateKey BETWEEN 20250101 AND 20250331
# MAGIC OPTION (LABEL = 'Day5_QueryB_datekey_range');

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Query insights: a built-in set of views that record query history.
# MAGIC -- Entries can take a few minutes to appear. Compare elapsed time and rows for A vs B.
# MAGIC -- (On 1,500 rows both are instant; the point is the habit, which matters on millions of rows.)
# MAGIC SELECT TOP 10 *
# MAGIC FROM queryinsights.exec_requests_history
# MAGIC WHERE label LIKE 'Day5_%'
# MAGIC ORDER BY start_time DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- More insights views worth showing: slowest and most frequent queries in this warehouse.
# MAGIC SELECT TOP 5 * FROM queryinsights.long_running_queries ORDER BY median_total_elapsed_time_ms DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "sqldatawarehouse"
# META }

# MARKDOWN ********************

# ---
# # Recap, answer key and cleanup
# 
# ### Expected results
# | Check | Expected |
# |---|---|
# | `DimDate` / `DimCustomer` / `DimProduct` rows | 730 / 8 / 6 |
# | `stg.SalesOrders` / `FactSales` rows | 1,500 / 1,500 (also after the March reload) |
# | Orphan checks | 0 / 0 / 0 |
# | `SalesSummary` rows | 36 |
# 
# ### Key takeaways
# 1. The **SQL analytics endpoint** is read-only on a Lakehouse; the **Warehouse** is read/write T-SQL.
# 2. Design **grain first**, then facts, then dimensions; prefer **star** unless there is a reason to snowflake.
# 3. Keys are **NOT ENFORCED** — integrity is the loader's job.
# 4. Load with **set-based** statements: `COPY INTO` (files), `INSERT…SELECT` (table to table), `CTAS` (new table).
# 5. Wrap loads in **stored procedures with transactions and TRY/CATCH**; make them **idempotent**.
# 6. Tune with **model design, statistics, query shape, and Query insights** — there are no indexes to manage.
# 
# ### Discussion questions
# - Why do we store `UnitPrice` on the fact row if it is also in `DimProduct`?
# - What breaks if a new `CustomerCode` appears in staging that is missing from `DimCustomer`? How would you detect and handle it (hint: Notebook 2 shows an unknown-member idea)?
# - When would you choose a Lakehouse SQL endpoint instead of a Warehouse?
# 
# ### Optional cleanup (run only when finished)
# ```sql
# DROP VIEW  IF EXISTS dbo.vw_SalesByCategoryMonth;
# DROP VIEW  IF EXISTS dbo.vw_SalesDetail;
# DROP PROCEDURE IF EXISTS dbo.usp_RefreshSalesSummary;
# DROP PROCEDURE IF EXISTS dbo.usp_LoadFactSales;
# DROP TABLE IF EXISTS dbo.SalesSummary, dbo.FactSales, dbo.DimCategory, dbo.DimProduct, dbo.DimCustomer, dbo.DimDate, stg.SalesOrders;
# ```
# (Run the drops one statement per cell if the multi-table form is rejected.)
# 
# **Next:** open *Notebook 2 — Case Study 5: Banking Star Schema with SCD Type 2*.

