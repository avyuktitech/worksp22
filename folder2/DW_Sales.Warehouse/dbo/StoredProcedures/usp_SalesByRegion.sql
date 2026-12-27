-- ### STEP 7b | Create usp_SalesByRegion (run alone)
CREATE PROCEDURE dbo.usp_SalesByRegion
    @Year   INT         = NULL,
    @Region VARCHAR(20) = NULL
AS
BEGIN
    SELECT c.Region,
           d.MonthNumber,
           d.MonthName,
           SUM(f.SalesAmount) AS SalesAmount
    FROM dbo.FactSales f
    JOIN dbo.DimCustomer c ON c.CustomerKey = f.CustomerKey
    JOIN dbo.DimDate     d ON d.DateKey     = f.DateKey
    WHERE (@Year   IS NULL OR d.YearNumber = @Year)
      AND (@Region IS NULL OR c.Region     = @Region)
    GROUP BY c.Region, d.MonthNumber, d.MonthName
    ORDER BY c.Region, d.MonthNumber;
END;

GO