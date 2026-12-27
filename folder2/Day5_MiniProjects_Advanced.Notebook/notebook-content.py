# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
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

# MARKDOWN ********************

# # Day 5 · Mini Projects — ADVANCED level
# **Fabric Data Warehouse · T-SQL** · 3 production-style mini projects: **Banking**, **E-commerce**, **Employee Bonus**
# 
# | Project | Advanced themes |
# |---|---|
# | 1. Banking: incremental mart + fraud rules | **SCD Type 2** customers, **watermark-based incremental load**, **audit log**, reject quarantine, point-in-time keys, **rule-based fraud detection** (velocity, statistical outlier, structuring), month-end balances with `CTAS` |
# | 2. E-commerce: customer analytics | **Upsert pattern** (late returns), **RFM scoring** (`NTILE`), **cohort retention**, **market-basket** (support/confidence/lift), **Pareto / ABC**, moving averages, query labels and statistics |
# | 3. Employee bonus engine | **Effective-dated policy**, **budget pool allocation** with exact cent reconciliation (largest-remainder), versioned runs, **approval workflow** with `THROW`, what-if comparison, compa-ratio, quartiles, security options |
# 
# ### Prerequisites
# Notebook 1 and the **Intermediate** mini-projects: window functions, reject tables, idempotent procedures, `CTAS`, views.
# 
# ### How to run
# - Warehouse **`DW_Sales`** (or find/replace the name in the `%%tsql` lines). Open as a **Python** notebook, run top to bottom.
# - Schemas used: `advcommon`, `advbank`, `advecom`, `advhr` — independent of earlier notebooks.
# - Data is **synthetic and deterministic**, so every learner gets the same answer keys.
# - `CREATE VIEW/PROCEDURE` sit alone in their cell. If a cell with several `CREATE TABLE` statements fails in your tenant, run them one by one.
# - Every project ends with **PASS/FAIL tests**. Treat them as the definition of done.
# 
# ### Engineering conventions used throughout
# | Convention | Why |
# |---|---|
# | One **procedure per job**, wrapped in `TRY/CATCH` + transaction | A failed load never leaves half-written data |
# | **Audit table** written after every run | You can answer "what ran, when, how many rows?" |
# | Reject/quarantine instead of failing the whole load | One bad record must not block a million good ones |
# | No `MERGE`, no recursive CTE, no `IDENTITY` | Maximum portability across Fabric builds; each step is easy to test |
# | Business rules in **tables**, reasons stored with results | Explainable and changeable without code releases |


# MARKDOWN ********************

# ---
# # Setup · schemas, shared date dimension, audit and watermark tables

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE SCHEMA advcommon;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE SCHEMA advbank;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE SCHEMA advecom;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE SCHEMA advhr;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advcommon.DimDate;
# MAGIC 
# MAGIC CREATE TABLE advcommon.DimDate
# MAGIC (
# MAGIC     DateKey        int          NOT NULL,
# MAGIC     FullDate       date         NOT NULL,
# MAGIC     MonthNumber    smallint     NOT NULL,
# MAGIC     MonthName      varchar(20)  NOT NULL,
# MAGIC     QuarterNumber  smallint     NOT NULL,
# MAGIC     YearNumber     smallint     NOT NULL,
# MAGIC     DayName        varchar(20)  NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- 730 days (2025-01-01 .. 2026-12-31) from a generated numbers table.
# MAGIC INSERT INTO advcommon.DimDate
# MAGIC SELECT YEAR(x.d) * 10000 + MONTH(x.d) * 100 + DAY(x.d), x.d, MONTH(x.d),
# MAGIC        CAST(DATENAME(month, x.d) AS varchar(20)), DATEPART(quarter, x.d), YEAR(x.d),
# MAGIC        CAST(DATENAME(weekday, x.d) AS varchar(20))
# MAGIC FROM (
# MAGIC     SELECT DATEADD(day, n.n, CAST('2025-01-01' AS date)) AS d
# MAGIC     FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC     WHERE n.n < 730
# MAGIC ) AS x;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Shared ETL plumbing
# - **`EtlAudit`** — one row per procedure run: start/end, rows inserted, rows rejected, status, message.
# - **`Watermark`** — remembers the highest source key already loaded, so each run picks up **only new rows** (incremental load).
# - **`usp_LogEtl`** — the single place that writes audit rows. In `CATCH` blocks it is called *after* the rollback, so the failure is recorded even though the data change was undone.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advcommon.EtlAudit;
# MAGIC DROP TABLE IF EXISTS advcommon.Watermark;
# MAGIC 
# MAGIC CREATE TABLE advcommon.EtlAudit
# MAGIC (
# MAGIC     AuditID       int           NOT NULL,
# MAGIC     ProcName      varchar(100)  NOT NULL,
# MAGIC     StartTime     datetime2(6)  NOT NULL,
# MAGIC     EndTime       datetime2(6)  NOT NULL,
# MAGIC     RowsInserted  int           NOT NULL,
# MAGIC     RowsRejected  int           NOT NULL,
# MAGIC     Status        varchar(20)   NOT NULL,   -- Success / Failed
# MAGIC     Message       varchar(500)  NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advcommon.Watermark
# MAGIC (
# MAGIC     SourceName     varchar(100)  NOT NULL,
# MAGIC     LastLoadedKey  int           NOT NULL,
# MAGIC     UpdatedAt      datetime2(6)  NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE advcommon.usp_LogEtl
# MAGIC     @ProcName     varchar(100),
# MAGIC     @Status       varchar(20),
# MAGIC     @RowsInserted int,
# MAGIC     @RowsRejected int,
# MAGIC     @Message      varchar(500),
# MAGIC     @StartTime    datetime2(6)
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     DECLARE @Id int;
# MAGIC     SELECT @Id = ISNULL(MAX(AuditID), 0) + 1 FROM advcommon.EtlAudit;     -- simple sequence (one job at a time)
# MAGIC 
# MAGIC     INSERT INTO advcommon.EtlAudit (AuditID, ProcName, StartTime, EndTime, RowsInserted, RowsRejected, Status, Message)
# MAGIC     SELECT @Id, @ProcName, @StartTime, SYSDATETIME(), @RowsInserted, @RowsRejected, @Status, @Message;
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ---
# # PROJECT 1 · Banking — incremental mart, SCD Type 2 and fraud rules (Advanced)
# 
# ### Business brief
# A bank needs a trustworthy transaction mart that (1) loads **only new transactions** every run, (2) keeps **customer segment and KYC risk history** so each transaction links to the customer *as they were that day*, (3) **quarantines** bad records, and (4) runs **fraud rules** that create alerts for investigators.
# 
# ### Architecture
# ```
#  SrcTxn (source, 5,010 rows) ──► usp_LoadFactTransaction_Incremental ──► FactTransaction (point-in-time CustomerKey)
#         ▲ watermark (LastLoadedKey)           ├──► TxnReject (quarantine)       └──► EtlAudit (every run)
#  StgCustomer ──► usp_LoadDimCustomer_SCD2 ──► DimCustomer (versions)
#  FactTransaction ──► usp_DetectFraud ──► FraudAlert        FactTransaction ──CTAS──► AccountMonthEnd
# ```
# 
# ### Fraud rules (all deterministic SQL)
# | Rule | Logic | Expected alerts |
# |---|---|---|
# | **R1 Velocity** | ≥ 4 outgoing transactions (Withdrawal/Transfer Out) on one account in one day | 1 |
# | **R2 Outlier** | Amount more than **3 standard deviations** above the account's own average | 1 |
# | **R3 Structuring** | ≥ 3 deposits of 8,000–9,999.99 on one account in one month (just under a 10,000 reporting threshold) | 1 |
# 
# ### Answer key (summary)
# | Item | Expected |
# |---|---|
# | `DimCustomer` versions / current rows | 24 / 20 (4 customers changed in July) |
# | `SrcTxn` rows | 5,010 (5,000 regular + 9 injected fraud-pattern rows + 1 bad row) |
# | After 3 incremental runs: `FactTransaction` / `TxnReject` | 5,009 / 1; third run loads **0** rows |
# | `FraudAlert` | 3 (one per rule) |


# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advbank.AccountMonthEnd;
# MAGIC DROP TABLE IF EXISTS advbank.FraudAlert;
# MAGIC DROP TABLE IF EXISTS advbank.TxnReject;
# MAGIC DROP TABLE IF EXISTS advbank.FactTransaction;
# MAGIC DROP TABLE IF EXISTS advbank.SrcTxn;
# MAGIC DROP TABLE IF EXISTS advbank.DimAccount;
# MAGIC DROP TABLE IF EXISTS advbank.DimCustomer;
# MAGIC DROP TABLE IF EXISTS advbank.StgCustomer;
# MAGIC DROP TABLE IF EXISTS advbank.DimTxnType;
# MAGIC 
# MAGIC -- Reset the watermark for this source to "nothing loaded yet".
# MAGIC DELETE FROM advcommon.Watermark WHERE SourceName = 'advbank.SrcTxn';
# MAGIC INSERT INTO advcommon.Watermark (SourceName, LastLoadedKey, UpdatedAt)
# MAGIC SELECT 'advbank.SrcTxn', 0, SYSDATETIME();

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE advbank.DimTxnType
# MAGIC (
# MAGIC     TxnTypeKey   int          NOT NULL,
# MAGIC     TxnTypeName  varchar(20)  NOT NULL,
# MAGIC     Direction    smallint     NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advbank.StgCustomer
# MAGIC (
# MAGIC     CustomerID  varchar(10)   NOT NULL,
# MAGIC     FullName    varchar(100)  NOT NULL,
# MAGIC     Segment     varchar(20)   NOT NULL,
# MAGIC     KYCRisk     varchar(10)   NOT NULL
# MAGIC );
# MAGIC 
# MAGIC -- SCD Type 2: tracked attributes are Segment and KYCRisk. One surrogate key per version.
# MAGIC CREATE TABLE advbank.DimCustomer
# MAGIC (
# MAGIC     CustomerKey    int           NOT NULL,
# MAGIC     CustomerID     varchar(10)   NOT NULL,
# MAGIC     FullName       varchar(100)  NOT NULL,
# MAGIC     Segment        varchar(20)   NOT NULL,
# MAGIC     KYCRisk        varchar(10)   NOT NULL,
# MAGIC     EffectiveFrom  date          NOT NULL,
# MAGIC     EffectiveTo    date          NOT NULL,
# MAGIC     IsCurrent      bit           NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advbank.DimAccount
# MAGIC (
# MAGIC     AccountKey   int          NOT NULL,
# MAGIC     AccountNo    varchar(12)  NOT NULL,
# MAGIC     CustomerID   varchar(10)  NOT NULL,   -- business key; the customer VERSION is chosen at fact-load time
# MAGIC     AccountType  varchar(20)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC -- The "source system" table. In real life this is a Lakehouse table, a shortcut, or a mirrored database.
# MAGIC CREATE TABLE advbank.SrcTxn
# MAGIC (
# MAGIC     TxnID        int            NOT NULL,
# MAGIC     TxnDate      date           NOT NULL,
# MAGIC     AccountNo    varchar(12)    NOT NULL,
# MAGIC     TxnTypeName  varchar(20)    NOT NULL,
# MAGIC     Amount       decimal(14,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advbank.FactTransaction
# MAGIC (
# MAGIC     TxnID         int            NOT NULL,
# MAGIC     DateKey       int            NOT NULL,
# MAGIC     AccountKey    int            NOT NULL,
# MAGIC     CustomerKey   int            NOT NULL,   -- customer version valid on the transaction date
# MAGIC     TxnTypeKey    int            NOT NULL,
# MAGIC     Amount        decimal(14,2)  NOT NULL,
# MAGIC     SignedAmount  decimal(14,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advbank.TxnReject
# MAGIC (
# MAGIC     TxnID        int            NOT NULL,
# MAGIC     TxnDate      date           NOT NULL,
# MAGIC     AccountNo    varchar(12)    NOT NULL,
# MAGIC     TxnTypeName  varchar(20)    NOT NULL,
# MAGIC     Amount       decimal(14,2)  NOT NULL,
# MAGIC     Reason       varchar(100)   NOT NULL,
# MAGIC     RejectedAt   datetime2(6)   NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advbank.FraudAlert
# MAGIC (
# MAGIC     AlertID     int           NOT NULL,
# MAGIC     RuleCode    varchar(20)   NOT NULL,
# MAGIC     AccountKey  int           NOT NULL,
# MAGIC     TxnID       int           NULL,        -- NULL when the alert is about a pattern, not one transaction
# MAGIC     AlertDate   date          NOT NULL,
# MAGIC     Severity    varchar(10)   NOT NULL,
# MAGIC     Detail      varchar(200)  NOT NULL,
# MAGIC     CreatedAt   datetime2(6)  NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC INSERT INTO advbank.DimTxnType (TxnTypeKey, TxnTypeName, Direction) VALUES
# MAGIC (1, 'Deposit', 1), (2, 'Withdrawal', -1), (3, 'Transfer In', 1),
# MAGIC (4, 'Transfer Out', -1), (5, 'Fee', -1), (6, 'Interest', 1);

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 1 — SCD Type 2 customer load
# Same two-step technique as Notebook 2 (**expire changed rows, then insert a new current row for anyone without one**), now tracking `Segment` **and** `KYCRisk`. Inside one transaction, and logged to `EtlAudit`.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE advbank.usp_LoadDimCustomer_SCD2
# MAGIC     @LoadDate date
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     DECLARE @High   date = '9999-12-31';
# MAGIC     DECLARE @MaxKey int;
# MAGIC     DECLARE @Rows   int;
# MAGIC     DECLARE @Start  datetime2(6) = SYSDATETIME();
# MAGIC     DECLARE @Err    varchar(500);
# MAGIC 
# MAGIC     BEGIN TRY
# MAGIC         BEGIN TRANSACTION;
# MAGIC 
# MAGIC         -- 1) EXPIRE: customers whose Segment or KYCRisk differs from the current version.
# MAGIC         UPDATE advbank.DimCustomer
# MAGIC         SET EffectiveTo = DATEADD(day, -1, @LoadDate), IsCurrent = 0
# MAGIC         WHERE IsCurrent = 1
# MAGIC           AND CustomerID IN (
# MAGIC                 SELECT s.CustomerID
# MAGIC                 FROM advbank.StgCustomer AS s
# MAGIC                 JOIN advbank.DimCustomer AS d ON d.CustomerID = s.CustomerID AND d.IsCurrent = 1
# MAGIC                 WHERE s.Segment <> d.Segment OR s.KYCRisk <> d.KYCRisk
# MAGIC               );
# MAGIC 
# MAGIC         -- 2) INSERT: a new current version for everyone without a current row (new + just-expired).
# MAGIC         SELECT @MaxKey = ISNULL(MAX(CustomerKey), 0) FROM advbank.DimCustomer;
# MAGIC 
# MAGIC         INSERT INTO advbank.DimCustomer (CustomerKey, CustomerID, FullName, Segment, KYCRisk, EffectiveFrom, EffectiveTo, IsCurrent)
# MAGIC         SELECT CAST(@MaxKey + ROW_NUMBER() OVER (ORDER BY s.CustomerID) AS int),
# MAGIC                s.CustomerID, s.FullName, s.Segment, s.KYCRisk, @LoadDate, @High, 1
# MAGIC         FROM advbank.StgCustomer AS s
# MAGIC         WHERE NOT EXISTS (SELECT 1 FROM advbank.DimCustomer AS d WHERE d.CustomerID = s.CustomerID AND d.IsCurrent = 1);
# MAGIC 
# MAGIC         SELECT @Rows = COUNT(*) FROM advbank.DimCustomer WHERE EffectiveFrom = @LoadDate;   -- versions created on this date
# MAGIC 
# MAGIC         COMMIT TRANSACTION;
# MAGIC         EXEC advcommon.usp_LogEtl 'advbank.usp_LoadDimCustomer_SCD2', 'Success', @Rows, 0, 'OK', @Start;
# MAGIC     END TRY
# MAGIC     BEGIN CATCH
# MAGIC         IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
# MAGIC         SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
# MAGIC         EXEC advcommon.usp_LogEtl 'advbank.usp_LoadDimCustomer_SCD2', 'Failed', 0, 0, @Err, @Start;   -- logged AFTER rollback
# MAGIC         THROW;
# MAGIC     END CATCH
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Snapshot 1 (2025-01-01): 20 customers. Segment cycles Retail/Premier/Private, KYC risk Low/Low/Medium/High.
# MAGIC TRUNCATE TABLE advbank.StgCustomer;
# MAGIC 
# MAGIC INSERT INTO advbank.StgCustomer (CustomerID, FullName, Segment, KYCRisk)
# MAGIC SELECT 'CU' + RIGHT('000' + CAST(n.n + 1 AS varchar(3)), 3),
# MAGIC        'Customer ' + CAST(n.n + 1 AS varchar(3)),
# MAGIC        CASE n.n % 3 WHEN 0 THEN 'Retail' WHEN 1 THEN 'Premier' ELSE 'Private' END,
# MAGIC        CASE n.n % 4 WHEN 0 THEN 'Low' WHEN 1 THEN 'Low' WHEN 2 THEN 'Medium' ELSE 'High' END
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 20;
# MAGIC 
# MAGIC EXEC advbank.usp_LoadDimCustomer_SCD2 @LoadDate = '2025-01-01';

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Snapshot 2 (2025-07-01): some customers are upgraded to Private (every 7th) or re-rated High risk (every 5th).
# MAGIC -- Only genuine changes create new versions; the rest are untouched.
# MAGIC TRUNCATE TABLE advbank.StgCustomer;
# MAGIC 
# MAGIC INSERT INTO advbank.StgCustomer (CustomerID, FullName, Segment, KYCRisk)
# MAGIC SELECT 'CU' + RIGHT('000' + CAST(n.n + 1 AS varchar(3)), 3),
# MAGIC        'Customer ' + CAST(n.n + 1 AS varchar(3)),
# MAGIC        CASE WHEN n.n % 7 = 0 THEN 'Private'
# MAGIC             ELSE CASE n.n % 3 WHEN 0 THEN 'Retail' WHEN 1 THEN 'Premier' ELSE 'Private' END END,
# MAGIC        CASE WHEN n.n % 5 = 0 THEN 'High'
# MAGIC             ELSE CASE n.n % 4 WHEN 0 THEN 'Low' WHEN 1 THEN 'Low' WHEN 2 THEN 'Medium' ELSE 'High' END END
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 20;
# MAGIC 
# MAGIC EXEC advbank.usp_LoadDimCustomer_SCD2 @LoadDate = '2025-07-01';

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Customers with more than one version (the 4 that changed). Expected: CU001, CU006, CU008, CU011 with 2 versions each.
# MAGIC SELECT CustomerID, CustomerKey, Segment, KYCRisk, EffectiveFrom, EffectiveTo, IsCurrent
# MAGIC FROM advbank.DimCustomer
# MAGIC WHERE CustomerID IN (SELECT CustomerID FROM advbank.DimCustomer GROUP BY CustomerID HAVING COUNT(*) > 1)
# MAGIC ORDER BY CustomerID, EffectiveFrom;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 2 — Accounts and the source feed
# 40 accounts (each belongs to one of the 20 customers). The source feed has 5,000 regular transactions, **9 injected rows that deliberately contain fraud patterns**, and **1 invalid row** (unknown account).

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC INSERT INTO advbank.DimAccount (AccountKey, AccountNo, CustomerID, AccountType)
# MAGIC SELECT n.n + 1,
# MAGIC        'AC' + RIGHT('0000' + CAST(n.n + 1 AS varchar(4)), 4),
# MAGIC        'CU' + RIGHT('000' + CAST((n.n % 20) + 1 AS varchar(3)), 3),
# MAGIC        CASE n.n % 3 WHEN 0 THEN 'Savings' WHEN 1 THEN 'Current' ELSE 'Salary' END
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 40;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- 5,000 regular transactions (amounts 10.00 .. 5,000.00). Max regular amount is 5,000, so the injected cases stand out.
# MAGIC INSERT INTO advbank.SrcTxn (TxnID, TxnDate, AccountNo, TxnTypeName, Amount)
# MAGIC SELECT n.n + 1,
# MAGIC        DATEADD(day, n.n % 365, CAST('2025-01-01' AS date)),
# MAGIC        'AC' + RIGHT('0000' + CAST(((n.n * 7) + (n.n / 6)) % 40 + 1 AS varchar(4)), 4),
# MAGIC        CASE n.n % 6 WHEN 0 THEN 'Deposit' WHEN 1 THEN 'Withdrawal' WHEN 2 THEN 'Transfer In'
# MAGIC                     WHEN 3 THEN 'Transfer Out' WHEN 4 THEN 'Fee' ELSE 'Interest' END,
# MAGIC        CAST(((n.n * 37) % 500 + 1) * 10 AS decimal(14,2))
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 5000;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Injected scenarios (IDs 5001+ so they arrive in a later incremental batch):
# MAGIC --   R1 velocity     : AC0007 makes five withdrawals on 2025-03-10
# MAGIC --   R3 structuring  : AC0012 deposits just under 10,000 three times in May
# MAGIC --   R2 outlier      : AC0021 withdraws 75,000 (regular maximum is 5,000)
# MAGIC --   invalid account : AC9999 does not exist -> must go to the reject table
# MAGIC INSERT INTO advbank.SrcTxn (TxnID, TxnDate, AccountNo, TxnTypeName, Amount) VALUES
# MAGIC (5001, '2025-03-10', 'AC0007', 'Withdrawal',  200.00),
# MAGIC (5002, '2025-03-10', 'AC0007', 'Withdrawal',  300.00),
# MAGIC (5003, '2025-03-10', 'AC0007', 'Withdrawal',  250.00),
# MAGIC (5004, '2025-03-10', 'AC0007', 'Withdrawal',  400.00),
# MAGIC (5005, '2025-03-10', 'AC0007', 'Withdrawal',  350.00),
# MAGIC (5006, '2025-05-05', 'AC0012', 'Deposit',    9500.00),
# MAGIC (5007, '2025-05-12', 'AC0012', 'Deposit',    9800.00),
# MAGIC (5008, '2025-05-20', 'AC0012', 'Deposit',    9900.00),
# MAGIC (5009, '2025-08-18', 'AC0021', 'Withdrawal', 75000.00),
# MAGIC (5010, '2025-06-15', 'AC9999', 'Deposit',    1000.00);
# MAGIC 
# MAGIC SELECT COUNT(*) AS source_rows, MAX(TxnID) AS max_txn_id FROM advbank.SrcTxn;   -- expect 5010 / 5010

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 3 — Incremental load with a watermark, point-in-time SCD2 lookup, rejects and audit
# **Algorithm per run**
# 1. Read `LastLoadedKey` from `Watermark`.
# 2. Take the next `@BatchSize` source ids: `TxnID > LastLoadedKey AND TxnID <= LastLoadedKey + @BatchSize`.
# 3. Insert matches into the fact: account, type, date **and the customer version valid on the transaction date** (`TxnDate BETWEEN EffectiveFrom AND EffectiveTo`).
# 4. Insert unmatched rows into `TxnReject` with a reason.
# 5. Advance the watermark to the highest source id **actually processed**, then write the audit row.
# 
# If anything fails, the transaction rolls back **including the watermark**, so the next run retries the same rows — no gaps, no duplicates.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE advbank.usp_LoadFactTransaction_Incremental
# MAGIC     @BatchSize int = 3000
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     DECLARE @Last   int;
# MAGIC     DECLARE @Upper  int;
# MAGIC     DECLARE @NewMax int;
# MAGIC     DECLARE @Ins    int;
# MAGIC     DECLARE @Rej    int;
# MAGIC     DECLARE @Start  datetime2(6) = SYSDATETIME();
# MAGIC     DECLARE @Err    varchar(500);
# MAGIC 
# MAGIC     BEGIN TRY
# MAGIC         BEGIN TRANSACTION;
# MAGIC 
# MAGIC         SELECT @Last = LastLoadedKey FROM advcommon.Watermark WHERE SourceName = 'advbank.SrcTxn';
# MAGIC         SET @Upper = @Last + @BatchSize;
# MAGIC 
# MAGIC         -- Highest id inside this batch window (stays at @Last when there is nothing new).
# MAGIC         SELECT @NewMax = ISNULL(MAX(TxnID), @Last) FROM advbank.SrcTxn WHERE TxnID > @Last AND TxnID <= @Upper;
# MAGIC 
# MAGIC         -- GOOD ROWS - note the point-in-time join to the SCD2 dimension.
# MAGIC         INSERT INTO advbank.FactTransaction (TxnID, DateKey, AccountKey, CustomerKey, TxnTypeKey, Amount, SignedAmount)
# MAGIC         SELECT s.TxnID, d.DateKey, a.AccountKey, c.CustomerKey, t.TxnTypeKey, s.Amount,
# MAGIC                CAST(s.Amount * t.Direction AS decimal(14,2))
# MAGIC         FROM advbank.SrcTxn      AS s
# MAGIC         JOIN advcommon.DimDate   AS d ON d.FullDate    = s.TxnDate
# MAGIC         JOIN advbank.DimAccount  AS a ON a.AccountNo   = s.AccountNo
# MAGIC         JOIN advbank.DimTxnType  AS t ON t.TxnTypeName = s.TxnTypeName
# MAGIC         JOIN advbank.DimCustomer AS c ON c.CustomerID  = a.CustomerID
# MAGIC                                      AND s.TxnDate BETWEEN c.EffectiveFrom AND c.EffectiveTo
# MAGIC         WHERE s.TxnID > @Last AND s.TxnID <= @Upper;
# MAGIC 
# MAGIC         -- BAD ROWS - anything in the window that did not land in the fact (anti-join on TxnID).
# MAGIC         INSERT INTO advbank.TxnReject (TxnID, TxnDate, AccountNo, TxnTypeName, Amount, Reason, RejectedAt)
# MAGIC         SELECT s.TxnID, s.TxnDate, s.AccountNo, s.TxnTypeName, s.Amount,
# MAGIC                CASE WHEN NOT EXISTS (SELECT 1 FROM advbank.DimAccount a WHERE a.AccountNo = s.AccountNo)
# MAGIC                          THEN 'Unknown account number'
# MAGIC                     WHEN NOT EXISTS (SELECT 1 FROM advbank.DimTxnType t WHERE t.TxnTypeName = s.TxnTypeName)
# MAGIC                          THEN 'Unknown transaction type'
# MAGIC                     ELSE 'No customer version valid on transaction date' END,
# MAGIC                SYSDATETIME()
# MAGIC         FROM advbank.SrcTxn AS s
# MAGIC         WHERE s.TxnID > @Last AND s.TxnID <= @Upper
# MAGIC           AND s.TxnID NOT IN (SELECT TxnID FROM advbank.FactTransaction WHERE TxnID > @Last AND TxnID <= @Upper);
# MAGIC 
# MAGIC         SELECT @Ins = COUNT(*) FROM advbank.FactTransaction WHERE TxnID > @Last AND TxnID <= @Upper;
# MAGIC         SELECT @Rej = COUNT(*) FROM advbank.TxnReject       WHERE TxnID > @Last AND TxnID <= @Upper;
# MAGIC 
# MAGIC         -- ADVANCE THE WATERMARK (inside the same transaction as the data).
# MAGIC         UPDATE advcommon.Watermark
# MAGIC         SET LastLoadedKey = @NewMax, UpdatedAt = SYSDATETIME()
# MAGIC         WHERE SourceName = 'advbank.SrcTxn';
# MAGIC 
# MAGIC         COMMIT TRANSACTION;
# MAGIC 
# MAGIC         EXEC advcommon.usp_LogEtl 'advbank.usp_LoadFactTransaction_Incremental', 'Success', @Ins, @Rej, 'OK', @Start;
# MAGIC     END TRY
# MAGIC     BEGIN CATCH
# MAGIC         IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
# MAGIC         SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
# MAGIC         EXEC advcommon.usp_LogEtl 'advbank.usp_LoadFactTransaction_Incremental', 'Failed', 0, 0, @Err, @Start;
# MAGIC         THROW;
# MAGIC     END CATCH
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- RUN 1: first 3,000 ids.
# MAGIC EXEC advbank.usp_LoadFactTransaction_Incremental @BatchSize = 3000;
# MAGIC SELECT (SELECT COUNT(*) FROM advbank.FactTransaction) AS fact_rows,           -- expect 3000
# MAGIC        (SELECT LastLoadedKey FROM advcommon.Watermark WHERE SourceName = 'advbank.SrcTxn') AS watermark;   -- expect 3000

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- RUN 2: next window (3001 .. 6000) picks up the remaining 2,010 rows including the injected cases and the bad row.
# MAGIC EXEC advbank.usp_LoadFactTransaction_Incremental @BatchSize = 3000;
# MAGIC SELECT (SELECT COUNT(*) FROM advbank.FactTransaction) AS fact_rows,           -- expect 5009
# MAGIC        (SELECT COUNT(*) FROM advbank.TxnReject)       AS rejected_rows,       -- expect 1
# MAGIC        (SELECT LastLoadedKey FROM advcommon.Watermark WHERE SourceName = 'advbank.SrcTxn') AS watermark;   -- expect 5010

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- RUN 3: nothing new -> 0 rows, watermark unchanged. This proves the load is incremental and re-runnable.
# MAGIC EXEC advbank.usp_LoadFactTransaction_Incremental @BatchSize = 3000;
# MAGIC 
# MAGIC -- The audit trail records all runs, including the "empty" one.
# MAGIC SELECT AuditID, ProcName, RowsInserted, RowsRejected, Status, Message, StartTime, EndTime
# MAGIC FROM advcommon.EtlAudit
# MAGIC ORDER BY AuditID;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT * FROM advbank.TxnReject;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# **Point-in-time check.** Customer CU001 became *Private / High risk* on 2025-07-01. Transactions before that date must point at the old version, transactions after at the new one.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT c.CustomerKey, c.Segment, c.KYCRisk, c.EffectiveFrom, c.EffectiveTo,
# MAGIC        MIN(d.FullDate) AS first_txn, MAX(d.FullDate) AS last_txn, COUNT(*) AS txns
# MAGIC FROM advbank.FactTransaction AS f
# MAGIC JOIN advbank.DimCustomer AS c ON c.CustomerKey = f.CustomerKey
# MAGIC JOIN advcommon.DimDate   AS d ON d.DateKey     = f.DateKey
# MAGIC WHERE c.CustomerID = 'CU001'
# MAGIC GROUP BY c.CustomerKey, c.Segment, c.KYCRisk, c.EffectiveFrom, c.EffectiveTo
# MAGIC ORDER BY c.EffectiveFrom;       -- each version's transactions fall inside its own date range

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 4 — Fraud rules procedure
# One procedure, three rules, one alerts table. It is re-runnable (`TRUNCATE` first) and reads only from the fact.
# 
# **R2 explained:** per account we compute the mean and the mean of squares with window functions, then
# `std = SQRT(mean_of_squares − mean²)` and `z = (amount − mean) / std`. This avoids needing a `STDEV` function and shows how statistics are built from basic aggregates. `CAST … AS float` is used to avoid decimal overflow.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE advbank.usp_DetectFraud
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     DECLARE @Base  int;
# MAGIC     DECLARE @Total int;
# MAGIC     DECLARE @Start datetime2(6) = SYSDATETIME();
# MAGIC     DECLARE @Err   varchar(500);
# MAGIC 
# MAGIC     BEGIN TRY
# MAGIC         BEGIN TRANSACTION;
# MAGIC 
# MAGIC         TRUNCATE TABLE advbank.FraudAlert;
# MAGIC 
# MAGIC         -- R1: VELOCITY - four or more outgoing transactions on one account in one day.
# MAGIC         SELECT @Base = ISNULL(MAX(AlertID), 0) FROM advbank.FraudAlert;
# MAGIC         INSERT INTO advbank.FraudAlert (AlertID, RuleCode, AccountKey, TxnID, AlertDate, Severity, Detail, CreatedAt)
# MAGIC         SELECT CAST(@Base + ROW_NUMBER() OVER (ORDER BY v.AccountKey, v.FullDate) AS int),
# MAGIC                'R1_VELOCITY', v.AccountKey, CAST(NULL AS int), v.FullDate, 'High',
# MAGIC                'Outgoing transactions in one day: ' + CAST(v.txn_count AS varchar(10)) + ', total ' + CAST(v.total_out AS varchar(30)),
# MAGIC                SYSDATETIME()
# MAGIC         FROM (
# MAGIC             SELECT f.AccountKey, d.FullDate, COUNT(*) AS txn_count, SUM(f.Amount) AS total_out
# MAGIC             FROM advbank.FactTransaction AS f
# MAGIC             JOIN advcommon.DimDate  AS d ON d.DateKey    = f.DateKey
# MAGIC             JOIN advbank.DimTxnType AS t ON t.TxnTypeKey = f.TxnTypeKey
# MAGIC             WHERE t.TxnTypeName IN ('Withdrawal', 'Transfer Out')
# MAGIC             GROUP BY f.AccountKey, d.FullDate
# MAGIC             HAVING COUNT(*) >= 4
# MAGIC         ) AS v;
# MAGIC 
# MAGIC         -- R2: OUTLIER - amount more than 3 standard deviations above the account's own mean.
# MAGIC         SELECT @Base = ISNULL(MAX(AlertID), 0) FROM advbank.FraudAlert;
# MAGIC         INSERT INTO advbank.FraudAlert (AlertID, RuleCode, AccountKey, TxnID, AlertDate, Severity, Detail, CreatedAt)
# MAGIC         SELECT CAST(@Base + ROW_NUMBER() OVER (ORDER BY z.TxnID) AS int),
# MAGIC                'R2_OUTLIER', z.AccountKey, z.TxnID, z.FullDate, 'Medium',
# MAGIC                'Amount ' + CAST(z.Amount AS varchar(30)) + ' is ' + CAST(CAST(z.zscore AS decimal(8,2)) AS varchar(20))
# MAGIC                          + ' standard deviations above the account average',
# MAGIC                SYSDATETIME()
# MAGIC         FROM (
# MAGIC             SELECT s.TxnID, s.AccountKey, s.FullDate, s.Amount,
# MAGIC                    (s.amt - s.mean_amt)
# MAGIC                    / NULLIF(SQRT(CASE WHEN s.mean_sq - s.mean_amt * s.mean_amt > 0
# MAGIC                                       THEN s.mean_sq - s.mean_amt * s.mean_amt ELSE 0 END), 0) AS zscore
# MAGIC             FROM (
# MAGIC                 SELECT f.TxnID, f.AccountKey, d.FullDate, f.Amount,
# MAGIC                        CAST(f.Amount AS float) AS amt,
# MAGIC                        AVG(CAST(f.Amount AS float)) OVER (PARTITION BY f.AccountKey)                              AS mean_amt,
# MAGIC                        AVG(CAST(f.Amount AS float) * CAST(f.Amount AS float)) OVER (PARTITION BY f.AccountKey)    AS mean_sq
# MAGIC                 FROM advbank.FactTransaction AS f
# MAGIC                 JOIN advcommon.DimDate AS d ON d.DateKey = f.DateKey
# MAGIC             ) AS s
# MAGIC         ) AS z
# MAGIC         WHERE z.zscore > 3;
# MAGIC 
# MAGIC         -- R3: STRUCTURING - three or more deposits of 8,000 - 9,999.99 on one account in one month.
# MAGIC         SELECT @Base = ISNULL(MAX(AlertID), 0) FROM advbank.FraudAlert;
# MAGIC         INSERT INTO advbank.FraudAlert (AlertID, RuleCode, AccountKey, TxnID, AlertDate, Severity, Detail, CreatedAt)
# MAGIC         SELECT CAST(@Base + ROW_NUMBER() OVER (ORDER BY g.AccountKey, g.last_date) AS int),
# MAGIC                'R3_STRUCTURING', g.AccountKey, CAST(NULL AS int), g.last_date, 'High',
# MAGIC                'Deposits just under 10,000 in one month: ' + CAST(g.deposits AS varchar(10)) + ', total ' + CAST(g.total AS varchar(30)),
# MAGIC                SYSDATETIME()
# MAGIC         FROM (
# MAGIC             SELECT f.AccountKey, d.YearNumber, d.MonthNumber, COUNT(*) AS deposits, SUM(f.Amount) AS total, MAX(d.FullDate) AS last_date
# MAGIC             FROM advbank.FactTransaction AS f
# MAGIC             JOIN advcommon.DimDate  AS d ON d.DateKey    = f.DateKey
# MAGIC             JOIN advbank.DimTxnType AS t ON t.TxnTypeKey = f.TxnTypeKey
# MAGIC             WHERE t.TxnTypeName = 'Deposit' AND f.Amount >= 8000 AND f.Amount < 10000
# MAGIC             GROUP BY f.AccountKey, d.YearNumber, d.MonthNumber
# MAGIC             HAVING COUNT(*) >= 3
# MAGIC         ) AS g;
# MAGIC 
# MAGIC         SELECT @Total = COUNT(*) FROM advbank.FraudAlert;
# MAGIC         COMMIT TRANSACTION;
# MAGIC         EXEC advcommon.usp_LogEtl 'advbank.usp_DetectFraud', 'Success', @Total, 0, 'OK', @Start;
# MAGIC     END TRY
# MAGIC     BEGIN CATCH
# MAGIC         IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
# MAGIC         SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
# MAGIC         EXEC advcommon.usp_LogEtl 'advbank.usp_DetectFraud', 'Failed', 0, 0, @Err, @Start;
# MAGIC         THROW;
# MAGIC     END CATCH
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC EXEC advbank.usp_DetectFraud;
# MAGIC 
# MAGIC -- Alerts enriched with WHO the customer was on the alert date (SCD2 range filter) - investigators need that context.
# MAGIC SELECT a.AlertID, a.RuleCode, a.Severity, ac.AccountNo, a.AlertDate, c.CustomerID, c.Segment, c.KYCRisk, a.Detail
# MAGIC FROM advbank.FraudAlert  AS a
# MAGIC JOIN advbank.DimAccount  AS ac ON ac.AccountKey = a.AccountKey
# MAGIC JOIN advbank.DimCustomer AS c  ON c.CustomerID  = ac.CustomerID
# MAGIC                               AND a.AlertDate BETWEEN c.EffectiveFrom AND c.EffectiveTo
# MAGIC ORDER BY a.AlertID;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 5 — Month-end balances with `CTAS` and a cumulative window
# First aggregate to *account × month*, then a cumulative `SUM … OVER` gives the **closing balance** after each month (there is no opening balance in this synthetic data).

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advbank.AccountMonthEnd;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE advbank.AccountMonthEnd
# MAGIC AS
# MAGIC SELECT m.AccountKey, m.YearNumber, m.MonthNumber, m.net_flow,
# MAGIC        SUM(m.net_flow) OVER (PARTITION BY m.AccountKey
# MAGIC                              ORDER BY m.YearNumber, m.MonthNumber
# MAGIC                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS closing_balance
# MAGIC FROM (
# MAGIC     SELECT f.AccountKey, d.YearNumber, d.MonthNumber, SUM(f.SignedAmount) AS net_flow
# MAGIC     FROM advbank.FactTransaction AS f
# MAGIC     JOIN advcommon.DimDate AS d ON d.DateKey = f.DateKey
# MAGIC     GROUP BY f.AccountKey, d.YearNumber, d.MonthNumber
# MAGIC ) AS m;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Year-end closing balance for the five largest accounts, with each account's rank (December rows only).
# MAGIC SELECT TOP 5 ac.AccountNo, e.closing_balance,
# MAGIC        RANK() OVER (ORDER BY e.closing_balance DESC) AS balance_rank
# MAGIC FROM advbank.AccountMonthEnd AS e
# MAGIC JOIN advbank.DimAccount AS ac ON ac.AccountKey = e.AccountKey
# MAGIC WHERE e.YearNumber = 2025 AND e.MonthNumber = 12
# MAGIC ORDER BY e.closing_balance DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### ✅ Banking tests (definition of done)
# Every row must say **PASS**.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT 'Fact rows = 5009'                       AS test_name,
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advbank.FactTransaction) = 5009 THEN 'PASS' ELSE 'FAIL' END AS result
# MAGIC UNION ALL SELECT 'Reject rows = 1',
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advbank.TxnReject) = 1 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Money reconciles: source = fact + rejects',
# MAGIC        CASE WHEN (SELECT SUM(Amount) FROM advbank.SrcTxn)
# MAGIC                  = (SELECT SUM(Amount) FROM advbank.FactTransaction) + (SELECT SUM(Amount) FROM advbank.TxnReject)
# MAGIC             THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'DimCustomer: 24 versions, 20 current',
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advbank.DimCustomer) = 24
# MAGIC              AND (SELECT COUNT(*) FROM advbank.DimCustomer WHERE IsCurrent = 1) = 20 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'SCD2: exactly one current row per customer',
# MAGIC        CASE WHEN NOT EXISTS (SELECT CustomerID FROM advbank.DimCustomer WHERE IsCurrent = 1 GROUP BY CustomerID HAVING COUNT(*) <> 1)
# MAGIC             THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Watermark = 5010',
# MAGIC        CASE WHEN (SELECT LastLoadedKey FROM advcommon.Watermark WHERE SourceName = 'advbank.SrcTxn') = 5010 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Fraud alerts = 3 (one per rule)',
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advbank.FraudAlert) = 3
# MAGIC              AND (SELECT COUNT(DISTINCT RuleCode) FROM advbank.FraudAlert) = 3 THEN 'PASS' ELSE 'FAIL' END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### 🎯 Your turn — Banking (Advanced)
# 1. **New rule R4 "dormant account wakes up":** an account with no transactions for 90+ days that suddenly has a transaction ≥ 3,000. Use `LAG(date) OVER (PARTITION BY AccountKey ORDER BY …)` and `DATEDIFF`.
# 2. **Severity by risk:** raise an alert's severity to *Critical* when the customer's **KYC risk on that date** is *High* (use the SCD2 range join).
# 3. **Failure drill:** temporarily rename `advbank.DimTxnType`, run the incremental procedure, observe the *Failed* audit row **and** that the watermark did not move. Restore the table and re-run.
# 4. **Late-arriving change:** a customer's segment change is reported on 2025-08-01 but effective 2025-07-15. Which `DimCustomer` rows and which already-loaded facts are affected? Write the repair plan.

# MARKDOWN ********************

# ---
# # PROJECT 2 · E-commerce — customer analytics (Advanced)
# 
# ### Business brief
# Marketing wants to know **who the best customers are (RFM)**, **whether new customers come back (cohorts)**, **which products are bought together (basket)** and **which few products drive most revenue (Pareto/ABC)**. Returns arrive **later** than orders and must be applied to already-loaded facts.
# 
# ### Model
# `DimCustomer` (200) · `DimProduct` (12) · `FactOrderLine` — grain: **one product line on one order**. `LineID = OrderID × 10 + LineNumber` is a **single-column key** so late returns can be matched with a simple set-based `UPDATE`.
# 
# ### Answer key (summary)
# | Item | Expected |
# |---|---|
# | Customers / products | 200 / 12 |
# | Order lines / orders | 6,000 / 2,000 (3 lines per order) |
# | Lines marked returned by the late feed | 261 (return rate ≈ 4.35 %) |
# | Cohort month 0 retention | 100 % for every cohort |

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advecom.DailySales;
# MAGIC DROP TABLE IF EXISTS advecom.CustomerRFM;
# MAGIC DROP TABLE IF EXISTS advecom.CustomerMetrics;
# MAGIC DROP TABLE IF EXISTS advecom.FactOrderLine;
# MAGIC DROP TABLE IF EXISTS advecom.StgReturn;
# MAGIC DROP TABLE IF EXISTS advecom.StgOrderLine;
# MAGIC DROP TABLE IF EXISTS advecom.DimProduct;
# MAGIC DROP TABLE IF EXISTS advecom.DimCustomer;
# MAGIC 
# MAGIC CREATE TABLE advecom.DimCustomer
# MAGIC (
# MAGIC     CustomerKey  int          NOT NULL,
# MAGIC     CustomerID   varchar(10)  NOT NULL,
# MAGIC     FullName     varchar(100) NOT NULL,
# MAGIC     City         varchar(50)  NOT NULL,
# MAGIC     SignupDate   date         NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advecom.DimProduct
# MAGIC (
# MAGIC     ProductKey   int            NOT NULL,
# MAGIC     SKU          varchar(10)    NOT NULL,
# MAGIC     ProductName  varchar(100)   NOT NULL,
# MAGIC     Category     varchar(50)    NOT NULL,
# MAGIC     ListPrice    decimal(10,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advecom.StgOrderLine
# MAGIC (
# MAGIC     LineID       int           NOT NULL,
# MAGIC     OrderID      int           NOT NULL,
# MAGIC     LineNumber       int           NOT NULL,
# MAGIC     OrderDate    date          NOT NULL,
# MAGIC     CustomerID   varchar(10)   NOT NULL,
# MAGIC     SKU          varchar(10)   NOT NULL,
# MAGIC     Qty          int           NOT NULL,
# MAGIC     DiscountPct  decimal(5,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC -- Late feed: lines customers sent back (arrives after the orders were loaded).
# MAGIC CREATE TABLE advecom.StgReturn
# MAGIC (
# MAGIC     LineID  int NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advecom.FactOrderLine
# MAGIC (
# MAGIC     LineID       int            NOT NULL,
# MAGIC     OrderID      int            NOT NULL,
# MAGIC     DateKey      int            NOT NULL,
# MAGIC     CustomerKey  int            NOT NULL,
# MAGIC     ProductKey   int            NOT NULL,
# MAGIC     Qty          int            NOT NULL,
# MAGIC     UnitPrice    decimal(10,2)  NOT NULL,
# MAGIC     DiscountPct  decimal(5,2)   NOT NULL,
# MAGIC     NetAmount    decimal(12,2)  NOT NULL,
# MAGIC     IsReturned   bit            NOT NULL
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC INSERT INTO advecom.DimProduct (ProductKey, SKU, ProductName, Category, ListPrice) VALUES
# MAGIC (1,  'SKU01', 'Wireless Earbuds',   'Electronics', 2999.00),
# MAGIC (2,  'SKU02', 'Smart Watch',        'Electronics', 7999.00),
# MAGIC (3,  'SKU03', 'Bluetooth Speaker',  'Electronics', 3499.00),
# MAGIC (4,  'SKU04', 'Cotton T-Shirt',     'Fashion',      799.00),
# MAGIC (5,  'SKU05', 'Denim Jeans',        'Fashion',     1999.00),
# MAGIC (6,  'SKU06', 'Running Shoes',      'Sports',      3999.00),
# MAGIC (7,  'SKU07', 'Yoga Mat',           'Sports',       899.00),
# MAGIC (8,  'SKU08', 'Dumbbell Set',       'Sports',      2499.00),
# MAGIC (9,  'SKU09', 'Coffee Maker',       'Home',        4499.00),
# MAGIC (10, 'SKU10', 'Air Fryer',          'Home',        5999.00),
# MAGIC (11, 'SKU11', 'Table Lamp',         'Home',        1299.00),
# MAGIC (12, 'SKU12', 'Backpack',           'Fashion',     1599.00);
# MAGIC 
# MAGIC INSERT INTO advecom.DimCustomer (CustomerKey, CustomerID, FullName, City, SignupDate)
# MAGIC SELECT n.n + 1,
# MAGIC        'EC' + RIGHT('0000' + CAST(n.n + 1 AS varchar(4)), 4),
# MAGIC        'Shopper ' + CAST(n.n + 1 AS varchar(4)),
# MAGIC        CASE n.n % 6 WHEN 0 THEN 'Bengaluru' WHEN 1 THEN 'Hyderabad' WHEN 2 THEN 'Mumbai'
# MAGIC                     WHEN 3 THEN 'Delhi' WHEN 4 THEN 'Kolkata' ELSE 'Ahmedabad' END,
# MAGIC        DATEADD(day, -1 * ((n.n * 11) % 400) - 1, CAST('2025-01-01' AS date))
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 200;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- 6,000 lines = 2,000 orders x 3 lines. o = n / 3 is the order index; the three SKUs inside an order are always different.
# MAGIC -- Customers place ~10 orders each at different times of the year, which makes cohorts and RFM meaningful.
# MAGIC INSERT INTO advecom.StgOrderLine (LineID, OrderID, LineNumber, OrderDate, CustomerID, SKU, Qty, DiscountPct)
# MAGIC SELECT ((n.n / 3) + 1) * 10 + (n.n % 3) + 1,
# MAGIC        (n.n / 3) + 1,
# MAGIC        (n.n % 3) + 1,
# MAGIC        DATEADD(day, ((n.n / 3) * 7) % 365, CAST('2025-01-01' AS date)),
# MAGIC        'EC' + RIGHT('0000' + CAST(((n.n / 3) * 37) % 200 + 1 AS varchar(4)), 4),
# MAGIC        'SKU' + RIGHT('00' + CAST((n.n * 5 + (n.n / 3)) % 12 + 1 AS varchar(2)), 2),
# MAGIC        (n.n % 3) + 1,
# MAGIC        CAST(((n.n / 3) % 4) * 0.05 AS decimal(5,2))
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 6000;
# MAGIC 
# MAGIC -- Late return feed: every 23rd line.
# MAGIC INSERT INTO advecom.StgReturn (LineID)
# MAGIC SELECT ((n.n / 3) + 1) * 10 + (n.n % 3) + 1
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 6000 AND n.n % 23 = 0;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Initial fact load: everything starts as NOT returned. Returns are applied afterwards (that is how they arrive in real life).
# MAGIC INSERT INTO advecom.FactOrderLine (LineID, OrderID, DateKey, CustomerKey, ProductKey, Qty, UnitPrice, DiscountPct, NetAmount, IsReturned)
# MAGIC SELECT s.LineID, s.OrderID, d.DateKey, c.CustomerKey, p.ProductKey, s.Qty, p.ListPrice, s.DiscountPct,
# MAGIC        CAST(s.Qty * p.ListPrice * (1 - s.DiscountPct) AS decimal(12,2)), 0
# MAGIC FROM advecom.StgOrderLine AS s
# MAGIC JOIN advcommon.DimDate    AS d ON d.FullDate   = s.OrderDate
# MAGIC JOIN advecom.DimCustomer  AS c ON c.CustomerID = s.CustomerID
# MAGIC JOIN advecom.DimProduct   AS p ON p.SKU        = s.SKU;
# MAGIC 
# MAGIC SELECT COUNT(*) AS fact_lines, COUNT(DISTINCT OrderID) AS orders FROM advecom.FactOrderLine;   -- 6000 / 2000

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 1 — Apply late returns (the update half of an *upsert*)
# No `MERGE` needed: because the key is a single column, one set-based `UPDATE … WHERE LineID IN (subquery)` flags the rows. It is **idempotent** — running it twice gives the same result.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT CAST(100.0 * SUM(CAST(IsReturned AS int)) / COUNT(*) AS decimal(5,2)) AS return_rate_before_pct
# MAGIC FROM advecom.FactOrderLine;      -- 0.00

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC UPDATE advecom.FactOrderLine
# MAGIC SET IsReturned = 1
# MAGIC WHERE LineID IN (SELECT LineID FROM advecom.StgReturn);

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT SUM(CAST(IsReturned AS int)) AS returned_lines,                                      -- expect 261
# MAGIC        CAST(100.0 * SUM(CAST(IsReturned AS int)) / COUNT(*) AS decimal(5,2)) AS return_rate_after_pct   -- about 4.35
# MAGIC FROM advecom.FactOrderLine;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 2 — Customer metrics with `CTAS`, then RFM scoring
# **RFM** = **R**ecency (days since last order) · **F**requency (number of orders) · **M**onetary (realised revenue). Each is scored 1–4 with `NTILE(4)`; **4 is best** (for recency we sort *descending* so the most recent customers get the highest score).
# 
# Reference date for recency: **2025-12-31**.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advecom.CustomerMetrics;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE advecom.CustomerMetrics
# MAGIC AS
# MAGIC SELECT f.CustomerKey,
# MAGIC        MIN(d.FullDate)                                                  AS first_order,
# MAGIC        MAX(d.FullDate)                                                  AS last_order,
# MAGIC        COUNT(DISTINCT f.OrderID)                                        AS orders,
# MAGIC        SUM(CASE WHEN f.IsReturned = 0 THEN f.NetAmount ELSE 0 END)      AS revenue     -- returns earn nothing
# MAGIC FROM advecom.FactOrderLine AS f
# MAGIC JOIN advcommon.DimDate     AS d ON d.DateKey = f.DateKey
# MAGIC GROUP BY f.CustomerKey;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advecom.CustomerRFM;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE advecom.CustomerRFM
# MAGIC AS
# MAGIC SELECT m.CustomerKey,
# MAGIC        DATEDIFF(day, m.last_order, CAST('2025-12-31' AS date))                         AS recency_days,
# MAGIC        m.orders                                                                        AS frequency,
# MAGIC        m.revenue                                                                       AS monetary,
# MAGIC        NTILE(4) OVER (ORDER BY DATEDIFF(day, m.last_order, CAST('2025-12-31' AS date)) DESC) AS r_score,
# MAGIC        NTILE(4) OVER (ORDER BY m.orders)                                               AS f_score,
# MAGIC        NTILE(4) OVER (ORDER BY m.revenue)                                              AS m_score
# MAGIC FROM advecom.CustomerMetrics AS m;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Turn scores into named segments (order of WHEN matters: the first match wins).
# MAGIC WITH labelled AS (
# MAGIC     SELECT r.*,
# MAGIC            CASE WHEN r_score >= 3 AND f_score >= 3 AND m_score >= 3 THEN 'Champions'
# MAGIC                 WHEN f_score >= 3 AND r_score >= 2                  THEN 'Loyal'
# MAGIC                 WHEN r_score <= 2 AND f_score >= 3                  THEN 'At risk'
# MAGIC                 WHEN r_score >= 3 AND f_score <= 2                  THEN 'Promising'
# MAGIC                 ELSE 'Hibernating' END AS segment
# MAGIC     FROM advecom.CustomerRFM AS r
# MAGIC )
# MAGIC SELECT segment,
# MAGIC        COUNT(*)                                   AS customers,
# MAGIC        CAST(AVG(CAST(recency_days AS float)) AS decimal(8,1)) AS avg_recency_days,
# MAGIC        CAST(AVG(CAST(frequency   AS float)) AS decimal(8,1)) AS avg_orders,
# MAGIC        CAST(AVG(monetary) AS decimal(14,2))       AS avg_revenue
# MAGIC FROM labelled
# MAGIC GROUP BY segment
# MAGIC ORDER BY avg_revenue DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 3 — Cohort retention
# A **cohort** = customers whose *first order* was in the same month. Retention at month *k* = share of that cohort that ordered again *k* months later. Months are turned into a single integer `year × 12 + month` so subtraction gives *months since first order*.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC WITH activity AS (                                    -- distinct (customer, active month)
# MAGIC     SELECT DISTINCT f.CustomerKey, d.YearNumber * 12 + d.MonthNumber AS month_idx
# MAGIC     FROM advecom.FactOrderLine AS f
# MAGIC     JOIN advcommon.DimDate     AS d ON d.DateKey = f.DateKey
# MAGIC ),
# MAGIC first_month AS (                                      -- each customer's cohort
# MAGIC     SELECT CustomerKey, MIN(month_idx) AS cohort_idx
# MAGIC     FROM activity
# MAGIC     GROUP BY CustomerKey
# MAGIC ),
# MAGIC cohort_size AS (
# MAGIC     SELECT cohort_idx, COUNT(*) AS size
# MAGIC     FROM first_month
# MAGIC     GROUP BY cohort_idx
# MAGIC )
# MAGIC SELECT (fm.cohort_idx - 1) / 12                                   AS cohort_year,
# MAGIC        fm.cohort_idx - ((fm.cohort_idx - 1) / 12) * 12            AS cohort_month,
# MAGIC        a.month_idx - fm.cohort_idx                                AS months_since_first,
# MAGIC        COUNT(*)                                                   AS active_customers,
# MAGIC        cs.size                                                    AS cohort_size,
# MAGIC        CAST(100.0 * COUNT(*) / cs.size AS decimal(5,1))           AS retention_pct
# MAGIC FROM activity     AS a
# MAGIC JOIN first_month  AS fm ON fm.CustomerKey = a.CustomerKey
# MAGIC JOIN cohort_size  AS cs ON cs.cohort_idx  = fm.cohort_idx
# MAGIC WHERE fm.cohort_idx <= 2025 * 12 + 3                  -- show the Jan-Mar cohorts only
# MAGIC   AND a.month_idx - fm.cohort_idx <= 5                -- first six months
# MAGIC GROUP BY fm.cohort_idx, a.month_idx - fm.cohort_idx, cs.size
# MAGIC ORDER BY fm.cohort_idx, months_since_first;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 4 — Market-basket analysis
# For every pair of products bought in the same order:
# 
# | Metric | Meaning |
# |---|---|
# | **Support** | share of all orders that contain both products |
# | **Confidence** (A→B) | of orders with A, the share that also contain B |
# | **Lift** | confidence ÷ share of orders with B. **> 1** means they are bought together more often than chance |
# 
# The self-join `a.ProductKey < b.ProductKey` produces each unordered pair exactly once.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC WITH lines AS (
# MAGIC     SELECT DISTINCT OrderID, ProductKey FROM advecom.FactOrderLine
# MAGIC ),
# MAGIC order_total AS (
# MAGIC     SELECT COUNT(DISTINCT OrderID) AS n_orders FROM lines
# MAGIC ),
# MAGIC product_orders AS (
# MAGIC     SELECT ProductKey, COUNT(*) AS n FROM lines GROUP BY ProductKey
# MAGIC ),
# MAGIC pairs AS (
# MAGIC     SELECT a.ProductKey AS prod_a, b.ProductKey AS prod_b, COUNT(*) AS together
# MAGIC     FROM lines AS a
# MAGIC     JOIN lines AS b ON a.OrderID = b.OrderID AND a.ProductKey < b.ProductKey
# MAGIC     GROUP BY a.ProductKey, b.ProductKey
# MAGIC )
# MAGIC SELECT TOP 10
# MAGIC        pa.ProductName AS product_a, pb.ProductName AS product_b, p.together AS orders_together,
# MAGIC        CAST(100.0 * p.together / ot.n_orders AS decimal(6,2))                                   AS support_pct,
# MAGIC        CAST(100.0 * p.together / poa.n AS decimal(6,2))                                         AS confidence_a_to_b_pct,
# MAGIC        CAST( (CAST(p.together AS float) / ot.n_orders)
# MAGIC            / ( (CAST(poa.n AS float) / ot.n_orders) * (CAST(pob.n AS float) / ot.n_orders) ) AS decimal(8,3)) AS lift
# MAGIC FROM pairs AS p
# MAGIC CROSS JOIN order_total        AS ot
# MAGIC JOIN product_orders           AS poa ON poa.ProductKey = p.prod_a
# MAGIC JOIN product_orders           AS pob ON pob.ProductKey = p.prod_b
# MAGIC JOIN advecom.DimProduct       AS pa  ON pa.ProductKey  = p.prod_a
# MAGIC JOIN advecom.DimProduct       AS pb  ON pb.ProductKey  = p.prod_b
# MAGIC ORDER BY lift DESC, orders_together DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 5 — Pareto / ABC classification
# Sort products by realised revenue, take the **cumulative share**, and classify: **A** = the products that make up the first 80 % of revenue, **B** = up to 95 %, **C** = the long tail.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC WITH rev AS (
# MAGIC     SELECT p.ProductKey, p.ProductName, p.Category,
# MAGIC            SUM(CASE WHEN f.IsReturned = 0 THEN f.NetAmount ELSE 0 END) AS revenue
# MAGIC     FROM advecom.FactOrderLine AS f
# MAGIC     JOIN advecom.DimProduct    AS p ON p.ProductKey = f.ProductKey
# MAGIC     GROUP BY p.ProductKey, p.ProductName, p.Category
# MAGIC ),
# MAGIC cum AS (
# MAGIC     SELECT *,
# MAGIC            SUM(revenue) OVER (ORDER BY revenue DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_revenue,
# MAGIC            SUM(revenue) OVER ()                                                                         AS total_revenue
# MAGIC     FROM rev
# MAGIC )
# MAGIC SELECT ProductName, Category, revenue,
# MAGIC        CAST(100.0 * running_revenue / total_revenue AS decimal(5,1)) AS cumulative_pct,
# MAGIC        CASE WHEN 100.0 * (running_revenue - revenue) / total_revenue < 80 THEN 'A'      -- started before the 80% mark
# MAGIC             WHEN 100.0 * (running_revenue - revenue) / total_revenue < 95 THEN 'B'
# MAGIC             ELSE 'C' END AS abc_class
# MAGIC FROM cum
# MAGIC ORDER BY revenue DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 6 — Daily trend with a 7-day moving average, materialised for dashboards
# `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` = today plus the six days before it. Stored with `CTAS` so BI tools read a small table.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advecom.DailySales;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE TABLE advecom.DailySales
# MAGIC AS
# MAGIC SELECT x.FullDate, x.orders, x.revenue,
# MAGIC        CAST(AVG(x.revenue) OVER (ORDER BY x.FullDate ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS decimal(18,2)) AS revenue_7d_avg
# MAGIC FROM (
# MAGIC     SELECT d.FullDate,
# MAGIC            COUNT(DISTINCT f.OrderID) AS orders,
# MAGIC            SUM(CASE WHEN f.IsReturned = 0 THEN f.NetAmount ELSE 0 END) AS revenue
# MAGIC     FROM advecom.FactOrderLine AS f
# MAGIC     JOIN advcommon.DimDate     AS d ON d.DateKey = f.DateKey
# MAGIC     GROUP BY d.FullDate
# MAGIC ) AS x;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT TOP 14 * FROM advecom.DailySales ORDER BY FullDate;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Step 7 — Performance habits: statistics and query labels
# After large loads refresh statistics on the columns used for joins/filters, and **label** important queries so you can find them in **Query insights**.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE STATISTICS st_advecom_fact_customer ON advecom.FactOrderLine (CustomerKey);

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC UPDATE STATISTICS advecom.FactOrderLine;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT c.City, COUNT(DISTINCT f.OrderID) AS orders, SUM(f.NetAmount) AS gross_revenue
# MAGIC FROM advecom.FactOrderLine AS f
# MAGIC JOIN advecom.DimCustomer   AS c ON c.CustomerKey = f.CustomerKey
# MAGIC GROUP BY c.City
# MAGIC ORDER BY gross_revenue DESC
# MAGIC OPTION (LABEL = 'Adv_Ecom_RevenueByCity');

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Query insights can lag by a few minutes. Look for the label above and compare elapsed time / rows.
# MAGIC SELECT TOP 5 *
# MAGIC FROM queryinsights.exec_requests_history
# MAGIC WHERE label LIKE 'Adv_Ecom%'
# MAGIC ORDER BY start_time DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### ✅ E-commerce tests

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT 'Fact lines = 6000 and orders = 2000' AS test_name,
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advecom.FactOrderLine) = 6000
# MAGIC              AND (SELECT COUNT(DISTINCT OrderID) FROM advecom.FactOrderLine) = 2000 THEN 'PASS' ELSE 'FAIL' END AS result
# MAGIC UNION ALL SELECT 'Returned lines = 261',
# MAGIC        CASE WHEN (SELECT SUM(CAST(IsReturned AS int)) FROM advecom.FactOrderLine) = 261 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'One RFM row per customer with orders',
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advecom.CustomerRFM) = (SELECT COUNT(DISTINCT CustomerKey) FROM advecom.FactOrderLine) THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'All 4 RFM score values are used',
# MAGIC        CASE WHEN (SELECT COUNT(DISTINCT r_score) FROM advecom.CustomerRFM) = 4 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Pareto: realised revenue = DailySales revenue',
# MAGIC        CASE WHEN (SELECT SUM(CASE WHEN IsReturned = 0 THEN NetAmount ELSE 0 END) FROM advecom.FactOrderLine)
# MAGIC                  = (SELECT SUM(revenue) FROM advecom.DailySales) THEN 'PASS' ELSE 'FAIL' END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### 🎯 Your turn — E-commerce (Advanced)
# 1. **Churn list:** customers in RFM segment *At risk* with monetary in the top half — a ready-made re-engagement campaign.
# 2. **Category affinity:** repeat the basket analysis at **category** level instead of product level.
# 3. **Cohort by acquisition city:** retention at month 3 split by `City`. Which city retains best?
# 4. **Refund correctness:** ensure re-running the return `UPDATE` cannot flip a *returned* line back. Then design the extension where the return feed also carries a **return date**, and explain why a single `UPDATE … IN` is no longer enough (hint: two-column values per key).

# MARKDOWN ********************

# ---
# # PROJECT 3 · Employee bonus engine (Advanced)
# 
# ### Business brief
# HR must run the annual bonus cycle with **auditability**: policies change by year, the finance team gives a **fixed pool**, every run must be reproducible and approved, and the payouts must add up to the pool **to the cent**.
# 
# ### Design
# | Concept | Implementation |
# |---|---|
# | Effective-dated policy | `BonusPolicy` rows carry `ValidFrom/ValidTo`; the run picks the version valid on **31-Dec of the review year** |
# | Rules | Attendance < 92 % halves the bonus; individual cap 15,000 |
# | Budget pool | If total entitlement exceeds `@PoolBudget`, everyone is scaled **pro rata** |
# | Exact reconciliation | Amounts are floored to cents; leftover cents go to the largest fractional remainders (**largest-remainder method**) |
# | Versioned runs | Every run gets a new `RunID`; nothing is overwritten (what-if scenarios stay comparable) |
# | Approval workflow | `usp_ApproveBonusRun` allows **one approved run per year** and throws business errors with `THROW` |
# 
# ### Answer key (summary)
# | Item | Expected |
# |---|---|
# | Departments / employees / rating rows | 5 / 200 / 400 |
# | Run 1 (2025, no pool) | scale factor 1, 200 rows, policy version 2 |
# | Run 2 (2025, pool = 80 % of run 1) | `TotalFinal = PoolBudget` exactly |
# | Run 3 (2024) | policy version **1** (older, lower percentages) |


# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC DROP TABLE IF EXISTS advhr.BonusRun;
# MAGIC DROP TABLE IF EXISTS advhr.BonusRunHeader;
# MAGIC DROP TABLE IF EXISTS advhr.StgRating;
# MAGIC DROP TABLE IF EXISTS advhr.BonusPolicy;
# MAGIC DROP TABLE IF EXISTS advhr.DimEmployee;
# MAGIC DROP TABLE IF EXISTS advhr.DimDepartment;
# MAGIC 
# MAGIC CREATE TABLE advhr.DimDepartment
# MAGIC (
# MAGIC     DeptKey          int           NOT NULL,
# MAGIC     DeptName         varchar(50)   NOT NULL,
# MAGIC     BonusMultiplier  decimal(4,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advhr.DimEmployee
# MAGIC (
# MAGIC     EmpKey      int            NOT NULL,
# MAGIC     EmpID       varchar(10)    NOT NULL,
# MAGIC     FullName    varchar(100)   NOT NULL,
# MAGIC     DeptKey     int            NOT NULL,
# MAGIC     Grade       varchar(5)     NOT NULL,
# MAGIC     HireDate    date           NOT NULL,
# MAGIC     BaseSalary  decimal(12,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC -- Effective-dated policy: several versions of the same rating -> percentage mapping.
# MAGIC CREATE TABLE advhr.BonusPolicy
# MAGIC (
# MAGIC     PolicyVersion  int           NOT NULL,
# MAGIC     Rating         int           NOT NULL,
# MAGIC     BonusPct       decimal(5,2)  NOT NULL,
# MAGIC     ValidFrom      date          NOT NULL,
# MAGIC     ValidTo        date          NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advhr.StgRating
# MAGIC (
# MAGIC     EmpID          varchar(10)   NOT NULL,
# MAGIC     ReviewYear     int           NOT NULL,
# MAGIC     Rating         int           NOT NULL,
# MAGIC     AttendancePct  decimal(5,2)  NOT NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advhr.BonusRunHeader
# MAGIC (
# MAGIC     RunID        int            NOT NULL,
# MAGIC     ReviewYear   int            NOT NULL,
# MAGIC     PoolBudget   decimal(14,2)  NULL,          -- NULL = unconstrained run
# MAGIC     ScaleFactor  decimal(18,10) NOT NULL,
# MAGIC     TotalRaw     decimal(14,2)  NOT NULL,
# MAGIC     TotalFinal   decimal(14,2)  NOT NULL,
# MAGIC     Status       varchar(20)    NOT NULL,      -- Pending / Approved / Superseded
# MAGIC     CreatedAt    datetime2(6)   NOT NULL,
# MAGIC     ApprovedBy   varchar(100)   NULL,
# MAGIC     ApprovedAt   datetime2(6)   NULL
# MAGIC );
# MAGIC 
# MAGIC CREATE TABLE advhr.BonusRun
# MAGIC (
# MAGIC     RunID             int            NOT NULL,
# MAGIC     ReviewYear        int            NOT NULL,
# MAGIC     EmpKey            int            NOT NULL,
# MAGIC     PolicyVersion     int            NOT NULL,
# MAGIC     Rating            int            NOT NULL,
# MAGIC     BaseSalary        decimal(12,2)  NOT NULL,
# MAGIC     BonusPct          decimal(5,2)   NOT NULL,
# MAGIC     DeptMultiplier    decimal(4,2)   NOT NULL,
# MAGIC     AttendanceFactor  decimal(3,2)   NOT NULL,
# MAGIC     RawBonus          decimal(14,2)  NOT NULL,   -- after attendance rule and cap, before pool scaling
# MAGIC     CapApplied        bit            NOT NULL,
# MAGIC     Allocated         decimal(14,2)  NOT NULL,   -- floor to cents after scaling
# MAGIC     RemainderFrac     decimal(18,6)  NOT NULL,   -- the fractional cent that was floored away
# MAGIC     FinalBonus        decimal(14,2)  NOT NULL    -- Allocated plus a leftover cent for the largest remainders
# MAGIC );

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC INSERT INTO advhr.DimDepartment (DeptKey, DeptName, BonusMultiplier) VALUES
# MAGIC (1, 'Engineering', 1.10), (2, 'Sales', 1.25), (3, 'Finance', 1.00), (4, 'HR', 0.90), (5, 'Operations', 1.00);
# MAGIC 
# MAGIC -- Version 1 applies to review year 2024; version 2 (richer) applies from 2025 onwards (open-ended).
# MAGIC INSERT INTO advhr.BonusPolicy (PolicyVersion, Rating, BonusPct, ValidFrom, ValidTo) VALUES
# MAGIC (1, 1, 0.00, '2024-01-01', '2024-12-31'), (1, 2, 0.02, '2024-01-01', '2024-12-31'), (1, 3, 0.04, '2024-01-01', '2024-12-31'),
# MAGIC (1, 4, 0.07, '2024-01-01', '2024-12-31'), (1, 5, 0.10, '2024-01-01', '2024-12-31'),
# MAGIC (2, 1, 0.00, '2025-01-01', '9999-12-31'), (2, 2, 0.03, '2025-01-01', '9999-12-31'), (2, 3, 0.06, '2025-01-01', '9999-12-31'),
# MAGIC (2, 4, 0.10, '2025-01-01', '9999-12-31'), (2, 5, 0.15, '2025-01-01', '9999-12-31');
# MAGIC 
# MAGIC -- 200 employees: 5 departments, grades G1..G4, salaries 40,000 .. 124,000.
# MAGIC INSERT INTO advhr.DimEmployee (EmpKey, EmpID, FullName, DeptKey, Grade, HireDate, BaseSalary)
# MAGIC SELECT n.n + 1,
# MAGIC        'E' + RIGHT('0000' + CAST(n.n + 1 AS varchar(4)), 4),
# MAGIC        'Employee ' + CAST(n.n + 1 AS varchar(4)),
# MAGIC        (n.n % 5) + 1,
# MAGIC        CASE n.n % 4 WHEN 0 THEN 'G1' WHEN 1 THEN 'G2' WHEN 2 THEN 'G3' ELSE 'G4' END,
# MAGIC        DATEADD(day, -1 * ((n.n * 53) % 2500) - 100, CAST('2025-01-01' AS date)),
# MAGIC        CAST(40000 + (n.n % 4) * 20000 + ((n.n * 37) % 25) * 1000 AS decimal(12,2))
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 200;
# MAGIC 
# MAGIC -- Ratings for two review years (n / 200 = 0 or 1).
# MAGIC INSERT INTO advhr.StgRating (EmpID, ReviewYear, Rating, AttendancePct)
# MAGIC SELECT 'E' + RIGHT('0000' + CAST((n.n % 200) + 1 AS varchar(4)), 4),
# MAGIC        2024 + (n.n / 200),
# MAGIC        ((n.n * 7 + (n.n / 200) * 2) % 5) + 1,
# MAGIC        CAST(90 + ((n.n * 5) % 10) AS decimal(5,2))
# MAGIC FROM (SELECT d0.n * 1 + d1.n * 10 + d2.n * 100 + d3.n * 1000 AS n FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d0(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d1(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d2(n) CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) AS d3(n)) AS n
# MAGIC WHERE n.n < 400;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### The bonus engine procedure
# **Walk-through (say it out loud in class):**
# 1. **Create a new `RunID`** (versioned run).
# 2. **Entitlement:** policy valid on 31-Dec → `Salary × Pct × DeptMultiplier × AttendanceFactor`, **capped**.
# 3. **Scale factor:** `1` unless the pool is smaller than the total entitlement, then `pool / total`.
# 4. **Floor to cents** (`Allocated`) and keep the lost fraction (`RemainderFrac`).
# 5. **Leftover cents** = `pool target − Σ Allocated`. Give **+0.01** to that many employees with the **largest remainders**. The total now equals the target **exactly**.
# 6. Write the **run header** (status *Pending*) and an **audit row**.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE advhr.usp_CalculateBonus
# MAGIC     @ReviewYear int,
# MAGIC     @PoolBudget decimal(14,2) = NULL          -- NULL = no pool constraint
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     DECLARE @Cap      decimal(12,2) = 15000.00;       -- individual cap
# MAGIC     DECLARE @AttFloor decimal(5,2)  = 92.00;          -- attendance rule
# MAGIC     DECLARE @AsOf     date = CAST(CAST(@ReviewYear AS varchar(4)) + '-12-31' AS date);   -- policy lookup date
# MAGIC     DECLARE @RunID int, @TotalRaw decimal(14,2), @Factor decimal(18,10), @Target decimal(14,2);
# MAGIC     DECLARE @Alloc decimal(14,2), @LeftCents int, @Rows int, @Final decimal(14,2);
# MAGIC     DECLARE @Start datetime2(6) = SYSDATETIME();
# MAGIC     DECLARE @Err varchar(500);
# MAGIC 
# MAGIC     BEGIN TRY
# MAGIC         BEGIN TRANSACTION;
# MAGIC 
# MAGIC         -- 1) New versioned run.
# MAGIC         SELECT @RunID = ISNULL(MAX(RunID), 0) + 1 FROM advhr.BonusRunHeader;
# MAGIC 
# MAGIC         -- 2) Entitlement per employee (inner query = uncapped, outer = cap + reason flag).
# MAGIC         INSERT INTO advhr.BonusRun
# MAGIC             (RunID, ReviewYear, EmpKey, PolicyVersion, Rating, BaseSalary, BonusPct, DeptMultiplier,
# MAGIC              AttendanceFactor, RawBonus, CapApplied, Allocated, RemainderFrac, FinalBonus)
# MAGIC         SELECT @RunID, @ReviewYear, x.EmpKey, x.PolicyVersion, x.Rating, x.BaseSalary, x.BonusPct, x.BonusMultiplier,
# MAGIC                x.AttendanceFactor,
# MAGIC                CASE WHEN x.Uncapped > @Cap THEN @Cap ELSE x.Uncapped END,
# MAGIC                CASE WHEN x.Uncapped > @Cap THEN 1 ELSE 0 END,
# MAGIC                0, 0, 0
# MAGIC         FROM (
# MAGIC             SELECT e.EmpKey, p.PolicyVersion, r.Rating, e.BaseSalary, p.BonusPct, dp.BonusMultiplier,
# MAGIC                    CAST(CASE WHEN r.AttendancePct < @AttFloor THEN 0.50 ELSE 1.00 END AS decimal(3,2)) AS AttendanceFactor,
# MAGIC                    CAST(e.BaseSalary * p.BonusPct * dp.BonusMultiplier
# MAGIC                         * (CASE WHEN r.AttendancePct < @AttFloor THEN 0.50 ELSE 1.00 END) AS decimal(14,2)) AS Uncapped
# MAGIC             FROM advhr.StgRating     AS r
# MAGIC             JOIN advhr.DimEmployee   AS e  ON e.EmpID    = r.EmpID
# MAGIC             JOIN advhr.DimDepartment AS dp ON dp.DeptKey = e.DeptKey
# MAGIC             JOIN advhr.BonusPolicy   AS p  ON p.Rating   = r.Rating
# MAGIC                                           AND @AsOf BETWEEN p.ValidFrom AND p.ValidTo    -- effective-dated policy
# MAGIC             WHERE r.ReviewYear = @ReviewYear
# MAGIC         ) AS x;
# MAGIC 
# MAGIC         -- 3) Scale factor.
# MAGIC         SELECT @TotalRaw = ISNULL(SUM(RawBonus), 0) FROM advhr.BonusRun WHERE RunID = @RunID;
# MAGIC         SET @Factor = CASE WHEN @PoolBudget IS NULL OR @TotalRaw = 0 OR @TotalRaw <= @PoolBudget
# MAGIC                            THEN 1
# MAGIC                            ELSE CAST(@PoolBudget / @TotalRaw AS decimal(18,10)) END;
# MAGIC 
# MAGIC         -- 4) Floor to cents and remember the fraction that was dropped.
# MAGIC         UPDATE advhr.BonusRun
# MAGIC         SET Allocated     = CAST(FLOOR(RawBonus * @Factor * 100) / 100 AS decimal(14,2)),
# MAGIC             RemainderFrac = CAST(RawBonus * @Factor * 100 - FLOOR(RawBonus * @Factor * 100) AS decimal(18,6))
# MAGIC         WHERE RunID = @RunID;
# MAGIC 
# MAGIC         -- 5) Largest-remainder distribution of the leftover cents.
# MAGIC         SET @Target = CAST(@TotalRaw * @Factor AS decimal(14,2));
# MAGIC         SELECT @Alloc = ISNULL(SUM(Allocated), 0) FROM advhr.BonusRun WHERE RunID = @RunID;
# MAGIC         SET @LeftCents = CAST(ROUND((@Target - @Alloc) * 100, 0) AS int);
# MAGIC 
# MAGIC         UPDATE advhr.BonusRun SET FinalBonus = Allocated WHERE RunID = @RunID;
# MAGIC 
# MAGIC         UPDATE advhr.BonusRun
# MAGIC         SET FinalBonus = Allocated + 0.01
# MAGIC         WHERE RunID = @RunID
# MAGIC           AND EmpKey IN (
# MAGIC                 SELECT q.EmpKey
# MAGIC                 FROM (SELECT EmpKey, ROW_NUMBER() OVER (ORDER BY RemainderFrac DESC, EmpKey) AS rn
# MAGIC                       FROM advhr.BonusRun WHERE RunID = @RunID) AS q
# MAGIC                 WHERE q.rn <= @LeftCents
# MAGIC               );
# MAGIC 
# MAGIC         -- 6) Header + audit.
# MAGIC         SELECT @Final = ISNULL(SUM(FinalBonus), 0), @Rows = COUNT(*) FROM advhr.BonusRun WHERE RunID = @RunID;
# MAGIC 
# MAGIC         INSERT INTO advhr.BonusRunHeader
# MAGIC             (RunID, ReviewYear, PoolBudget, ScaleFactor, TotalRaw, TotalFinal, Status, CreatedAt, ApprovedBy, ApprovedAt)
# MAGIC         SELECT @RunID, @ReviewYear, @PoolBudget, @Factor, @TotalRaw, @Final, 'Pending', SYSDATETIME(), NULL, NULL;
# MAGIC 
# MAGIC         COMMIT TRANSACTION;
# MAGIC         EXEC advcommon.usp_LogEtl 'advhr.usp_CalculateBonus', 'Success', @Rows, 0, 'OK', @Start;
# MAGIC 
# MAGIC         SELECT @RunID AS RunID, @ReviewYear AS ReviewYear, @PoolBudget AS PoolBudget, @Factor AS ScaleFactor,
# MAGIC                @TotalRaw AS TotalRaw, @Final AS TotalFinal, @LeftCents AS CentsRedistributed;
# MAGIC     END TRY
# MAGIC     BEGIN CATCH
# MAGIC         IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
# MAGIC         SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
# MAGIC         EXEC advcommon.usp_LogEtl 'advhr.usp_CalculateBonus', 'Failed', 0, 0, @Err, @Start;
# MAGIC         THROW;
# MAGIC     END CATCH
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Run 1 — 2025 with no pool constraint (what do the rules cost?)

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC EXEC advhr.usp_CalculateBonus @ReviewYear = 2025;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Run 2 — same year, finance only approves **80 %** of that amount

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Compute the pool in SQL (80% of run 1) so the notebook needs no copy/paste of numbers.
# MAGIC DECLARE @Pool decimal(14,2) = (SELECT CAST(TotalFinal * 0.80 AS decimal(14,2)) FROM advhr.BonusRunHeader WHERE RunID = 1);
# MAGIC 
# MAGIC EXEC advhr.usp_CalculateBonus @ReviewYear = 2025, @PoolBudget = @Pool;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Run 3 — review year 2024 (should pick the older policy version)

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC EXEC advhr.usp_CalculateBonus @ReviewYear = 2024;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Compare the runs side by side. TotalFinal of run 2 must equal its PoolBudget to the cent.
# MAGIC SELECT RunID, ReviewYear, PoolBudget, ScaleFactor, TotalRaw, TotalFinal, Status
# MAGIC FROM advhr.BonusRunHeader
# MAGIC ORDER BY RunID;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Which policy version did each run use? (Expect version 2 for 2025 runs, version 1 for 2024.)
# MAGIC SELECT RunID, PolicyVersion, COUNT(*) AS employees, SUM(CAST(CapApplied AS int)) AS capped
# MAGIC FROM advhr.BonusRun
# MAGIC GROUP BY RunID, PolicyVersion
# MAGIC ORDER BY RunID;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Approval workflow
# Business rules enforced in the database with `THROW` (custom error numbers ≥ 50000): only a *Pending* run can be approved, and only **one approved run per year**. Approving a run supersedes the other pending runs of that year.

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC CREATE OR ALTER PROCEDURE advhr.usp_ApproveBonusRun
# MAGIC     @RunID      int,
# MAGIC     @ApprovedBy varchar(100)
# MAGIC AS
# MAGIC BEGIN
# MAGIC     SET NOCOUNT ON;
# MAGIC     DECLARE @Status varchar(20);
# MAGIC     DECLARE @Year   int;
# MAGIC 
# MAGIC     SELECT @Status = Status, @Year = ReviewYear FROM advhr.BonusRunHeader WHERE RunID = @RunID;
# MAGIC 
# MAGIC     IF @Status IS NULL
# MAGIC         THROW 50001, 'Bonus run not found.', 1;
# MAGIC     IF @Status <> 'Pending'
# MAGIC         THROW 50002, 'Only a Pending run can be approved.', 1;
# MAGIC     IF EXISTS (SELECT 1 FROM advhr.BonusRunHeader WHERE ReviewYear = @Year AND Status = 'Approved')
# MAGIC         THROW 50003, 'An approved run already exists for this review year.', 1;
# MAGIC 
# MAGIC     UPDATE advhr.BonusRunHeader
# MAGIC     SET Status = 'Approved', ApprovedBy = @ApprovedBy, ApprovedAt = SYSDATETIME()
# MAGIC     WHERE RunID = @RunID;
# MAGIC 
# MAGIC     UPDATE advhr.BonusRunHeader
# MAGIC     SET Status = 'Superseded'
# MAGIC     WHERE ReviewYear = @Year AND RunID <> @RunID AND Status = 'Pending';
# MAGIC END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Finance picks run 2 (the budgeted run) for 2025.
# MAGIC EXEC advhr.usp_ApproveBonusRun @RunID = 2, @ApprovedBy = 'finance.controller@example.com';
# MAGIC 
# MAGIC SELECT RunID, ReviewYear, Status, ApprovedBy, ApprovedAt FROM advhr.BonusRunHeader ORDER BY RunID;
# MAGIC -- Expect: run 1 = Superseded, run 2 = Approved, run 3 (2024) = Pending

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# **Try the guard rails** (each statement raises an error on purpose — run them one at a time in the SQL editor, or skip):
# ```sql
# EXEC advhr.usp_ApproveBonusRun @RunID = 1, @ApprovedBy = 'x';   -- 50002: run 1 is Superseded, not Pending
# EXEC advhr.usp_ApproveBonusRun @RunID = 99, @ApprovedBy = 'x';  -- 50001: run not found
# ```

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- A reporting view over the approved run per year.
# MAGIC CREATE OR ALTER VIEW advhr.vw_ApprovedBonus
# MAGIC AS
# MAGIC SELECT h.ReviewYear, h.RunID, e.EmpID, e.FullName, dp.DeptName, e.Grade, e.BaseSalary,
# MAGIC        b.Rating, b.BonusPct, b.DeptMultiplier, b.AttendanceFactor, b.CapApplied, b.FinalBonus
# MAGIC FROM advhr.BonusRunHeader AS h
# MAGIC JOIN advhr.BonusRun       AS b  ON b.RunID = h.RunID
# MAGIC JOIN advhr.DimEmployee    AS e  ON e.EmpKey = b.EmpKey
# MAGIC JOIN advhr.DimDepartment  AS dp ON dp.DeptKey = e.DeptKey
# MAGIC WHERE h.Status = 'Approved';

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Analytics — fairness and distribution on the approved run

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Compa-ratio = salary / average salary of the same department AND grade. ~1.0 = at market; far from 1.0 deserves a look.
# MAGIC WITH ratios AS (
# MAGIC     SELECT FullName, DeptName, Grade, BaseSalary, FinalBonus,
# MAGIC            CAST(BaseSalary / AVG(BaseSalary) OVER (PARTITION BY DeptName, Grade) AS decimal(6,3)) AS compa_ratio
# MAGIC     FROM advhr.vw_ApprovedBonus
# MAGIC     WHERE ReviewYear = 2025
# MAGIC )
# MAGIC SELECT TOP 15 *
# MAGIC FROM ratios
# MAGIC WHERE compa_ratio < 0.80 OR compa_ratio > 1.20
# MAGIC ORDER BY ABS(compa_ratio - 1) DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- Bonus quartile inside each department (NTILE) and each quartile's share of the department pool.
# MAGIC WITH q AS (
# MAGIC     SELECT DeptName, FullName, FinalBonus,
# MAGIC            NTILE(4) OVER (PARTITION BY DeptName ORDER BY FinalBonus DESC) AS bonus_quartile      -- 1 = top 25 %
# MAGIC     FROM advhr.vw_ApprovedBonus
# MAGIC     WHERE ReviewYear = 2025
# MAGIC )
# MAGIC SELECT DeptName, bonus_quartile, COUNT(*) AS employees, SUM(FinalBonus) AS quartile_pool,
# MAGIC        CAST(100.0 * SUM(FinalBonus) / SUM(SUM(FinalBonus)) OVER (PARTITION BY DeptName) AS decimal(5,1)) AS pct_of_dept_pool
# MAGIC FROM q
# MAGIC GROUP BY DeptName, bonus_quartile
# MAGIC ORDER BY DeptName, bonus_quartile;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC -- What-if: how much did the budget scaling cost each department versus unconstrained run 1?
# MAGIC SELECT dp.DeptName,
# MAGIC        SUM(r1.FinalBonus)                         AS unconstrained_run1,
# MAGIC        SUM(r2.FinalBonus)                         AS budgeted_run2,
# MAGIC        SUM(r1.FinalBonus) - SUM(r2.FinalBonus)    AS reduction
# MAGIC FROM advhr.BonusRun AS r1
# MAGIC JOIN advhr.BonusRun AS r2 ON r2.EmpKey = r1.EmpKey AND r2.RunID = 2
# MAGIC JOIN advhr.DimEmployee   AS e  ON e.EmpKey  = r1.EmpKey
# MAGIC JOIN advhr.DimDepartment AS dp ON dp.DeptKey = e.DeptKey
# MAGIC WHERE r1.RunID = 1
# MAGIC GROUP BY dp.DeptName
# MAGIC ORDER BY reduction DESC;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Security options for HR data (discussion + optional run)
# Salary and bonus are sensitive. Fabric Warehouse supports several layers; try them in a **separate test warehouse** with a second test user, because they change who can see what:
# 
# ```sql
# -- 1) Column-level security: hide salary from a role.
# DENY SELECT ON advhr.DimEmployee (BaseSalary) TO [analyst_role];
# 
# -- 2) Dynamic data masking: store the real value, show a mask to non-privileged users.
# --    (set at table creation or with ALTER TABLE ... ALTER COLUMN ... ADD MASKED WITH (FUNCTION = 'default()'))
# -- BaseSalary decimal(12,2) MASKED WITH (FUNCTION = 'default()') NOT NULL
# 
# -- 3) Row-level security: managers only see their department.
# CREATE FUNCTION advhr.fn_DeptFilter(@DeptName varchar(50))
# RETURNS TABLE WITH SCHEMABINDING
# AS RETURN SELECT 1 AS allowed WHERE @DeptName = USER_NAME() OR USER_NAME() = 'dbo';
# -- CREATE SECURITY POLICY advhr.DeptPolicy ADD FILTER PREDICATE advhr.fn_DeptFilter(DeptName) ON <table with DeptName> WITH (STATE = ON);
# ```
# Discuss: which layer protects *copies* (Power BI semantic models, exports)? Which one should be implemented in the warehouse vs the semantic model?


# MARKDOWN ********************

# ### ✅ Bonus tests

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT 'Pool run reconciles to the cent (run 2 TotalFinal = PoolBudget)' AS test_name,
# MAGIC        CASE WHEN (SELECT TotalFinal FROM advhr.BonusRunHeader WHERE RunID = 2)
# MAGIC                  = (SELECT PoolBudget FROM advhr.BonusRunHeader WHERE RunID = 2) THEN 'PASS' ELSE 'FAIL' END AS result
# MAGIC UNION ALL SELECT 'Header total = sum of employee rows (all runs)',
# MAGIC        CASE WHEN NOT EXISTS (
# MAGIC                 SELECT h.RunID FROM advhr.BonusRunHeader AS h
# MAGIC                 JOIN (SELECT RunID, SUM(FinalBonus) AS s FROM advhr.BonusRun GROUP BY RunID) AS b ON b.RunID = h.RunID
# MAGIC                 WHERE h.TotalFinal <> b.s) THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Every run has 200 employees',
# MAGIC        CASE WHEN NOT EXISTS (SELECT RunID FROM advhr.BonusRun GROUP BY RunID HAVING COUNT(*) <> 200) THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'No bonus is negative or above the 15,000 cap',
# MAGIC        CASE WHEN (SELECT MIN(FinalBonus) FROM advhr.BonusRun) >= 0
# MAGIC              AND (SELECT MAX(FinalBonus) FROM advhr.BonusRun) <= 15000.00 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Policy versions: 2025 runs use v2, 2024 run uses v1',
# MAGIC        CASE WHEN (SELECT COUNT(DISTINCT PolicyVersion) FROM advhr.BonusRun WHERE ReviewYear = 2025) = 1
# MAGIC              AND (SELECT MAX(PolicyVersion) FROM advhr.BonusRun WHERE ReviewYear = 2025) = 2
# MAGIC              AND (SELECT MAX(PolicyVersion) FROM advhr.BonusRun WHERE ReviewYear = 2024) = 1 THEN 'PASS' ELSE 'FAIL' END
# MAGIC UNION ALL SELECT 'Exactly one approved run for 2025',
# MAGIC        CASE WHEN (SELECT COUNT(*) FROM advhr.BonusRunHeader WHERE ReviewYear = 2025 AND Status = 'Approved') = 1 THEN 'PASS' ELSE 'FAIL' END;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### 🎯 Your turn — Bonus engine (Advanced)
# 1. **New policy version 3** valid from 2026-01-01 with rating 5 at 18 %. Run review year 2026 (add 2026 ratings first) and prove version 3 is used while 2025 results do not change.
# 2. **Minimum bonus rule:** employees rated ≥ 3 with attendance ≥ 92 % receive at least 500. Where in the procedure must it go, *before or after* pool scaling, and why does it affect reconciliation?
# 3. **Department sub-pools:** change the procedure to accept a pool **per department** (a small table of department budgets) and reconcile each department to the cent.
# 4. **Audit:** query `EtlAudit` for the bonus runs and compute rows per run; then break the procedure on purpose (invalid cast) and confirm a *Failed* audit row exists and no partial `BonusRun` rows remain.

# MARKDOWN ********************

# ---
# # Final check — the audit trail across all projects

# CELL ********************

# MAGIC %%tsql -artifact DW_Sales -type Warehouse
# MAGIC SELECT ProcName, Status, COUNT(*) AS runs, SUM(RowsInserted) AS rows_inserted, SUM(RowsRejected) AS rows_rejected
# MAGIC FROM advcommon.EtlAudit
# MAGIC GROUP BY ProcName, Status
# MAGIC ORDER BY ProcName, Status;

# METADATA ********************

# META {
# META   "language": "sql",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# # Answer key and wrap-up
# 
# | Project | Check | Expected |
# |---|---|---|
# | Banking | SCD2 versions / current | 24 / 20 (CU001, CU006, CU008, CU011 have 2 versions) |
# | Banking | Fact / rejects / watermark | 5,009 / 1 / 5,010; run 3 loads 0 rows |
# | Banking | Fraud alerts | 3 (R1 on AC0007 / 2025-03-10, R2 txn 5009, R3 on AC0012 / May) |
# | E-commerce | Lines / orders / returned | 6,000 / 2,000 / 261 |
# | E-commerce | Cohort month 0 retention | 100 % |
# | Bonus | Run 2 `TotalFinal` vs `PoolBudget` | equal to the cent |
# | Bonus | Policy versions | 2025 → v2, 2024 → v1 |
# | All | PASS/FAIL cells | every row **PASS** |
# 
# ### What you practised (the advanced toolbox)
# - **Data engineering patterns:** SCD Type 2, point-in-time keys, watermark incremental loading, quarantine tables, audit logging, idempotent upserts without `MERGE`
# - **Analytics SQL:** `NTILE` (RFM, quartiles), cohort retention, market-basket support/confidence/lift, Pareto/ABC, moving averages, statistical outliers from window aggregates
# - **Business-rule engineering:** effective-dated policies, pool allocation with exact reconciliation, versioned runs, approval workflow with `THROW`
# - **Quality and operations:** PASS/FAIL tests, audit trail, statistics and query labels, security layers for sensitive data
# 
# ###  tips
# - Run each project's tests **before** letting learners start the "Your turn" tasks — it gives them a safety net.
# -  learners to *break* something on purpose (the failure drills): seeing a rolled-back, logged failure is what convinces people that the patterns matter.
# - Cleanup: drop objects in the four `adv*` schemas when finished (views and procedures first, then tables).

