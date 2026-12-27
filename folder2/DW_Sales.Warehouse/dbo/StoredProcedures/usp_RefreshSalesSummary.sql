-- ### STEP 9b | Create usp_RefreshSalesSummary (run alone)
CREATE PROCEDURE dbo.usp_RefreshSalesSummary
AS
BEGIN
    DROP TABLE IF EXISTS dbo.SalesSummaryMonthly;

    CREATE TABLE dbo.SalesSummaryMonthly AS
    SELECT d.YearNumber, d.MonthNumber, p.Category,
           SUM(f.Quantity)    AS Units,
           SUM(f.SalesAmount) AS SalesAmount
    FROM dbo.FactSales f
    JOIN dbo.DimDate    d ON d.DateKey    = f.DateKey
    JOIN dbo.DimProduct p ON p.ProductKey = f.ProductKey
    GROUP BY d.YearNumber, d.MonthNumber, p.Category;

    INSERT INTO dbo.etl_log (log_time, proc_name, rows_loaded, message)
    SELECT GETDATE(), 'usp_RefreshSalesSummary', COUNT(*), 'Summary rebuilt'
    FROM dbo.SalesSummaryMonthly;
END;

GO