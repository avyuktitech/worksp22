-- ### STEP 1b | Create vw_SalesByMonth (run alone)
CREATE VIEW dbo.vw_SalesByMonth AS
SELECT d.YearNumber,
       d.MonthNumber,
       d.MonthName,
       COUNT(DISTINCT f.SalesOrderID) AS Orders,
       SUM(f.Quantity)                AS Units,
       SUM(f.SalesAmount)             AS SalesAmount
FROM dbo.FactSales f
JOIN dbo.DimDate d ON d.DateKey = f.DateKey
GROUP BY d.YearNumber, d.MonthNumber, d.MonthName;

GO