-- ### STEP 5b | Create usp_LoadFactSales (run alone)
CREATE PROCEDURE dbo.usp_LoadFactSales
AS
BEGIN
    DECLARE @before INT, @after INT;

    BEGIN TRY
        BEGIN TRANSACTION;

        SET @before = (SELECT COUNT(*) FROM dbo.FactSales);

        INSERT INTO dbo.FactSales
              (SalesOrderID, OrderLine, DateKey, CustomerKey, ProductKey, Quantity, UnitPrice, DiscountAmount, SalesAmount)
        SELECT s.OrderID,
               s.OrderLine,
               YEAR(s.OrderDate) * 10000 + MONTH(s.OrderDate) * 100 + DAY(s.OrderDate),
               c.CustomerKey,
               p.ProductKey,
               s.Quantity,
               s.UnitPrice,
               s.Discount,
               s.Quantity * s.UnitPrice - s.Discount
        FROM stg.sales_raw s
        JOIN dbo.DimCustomer c ON c.CustomerID = s.CustomerID
        JOIN dbo.DimProduct  p ON p.ProductID  = s.ProductID
        WHERE NOT EXISTS (SELECT 1 FROM dbo.FactSales f
                          WHERE f.SalesOrderID = s.OrderID AND f.OrderLine = s.OrderLine);

        SET @after = (SELECT COUNT(*) FROM dbo.FactSales);

        INSERT INTO dbo.etl_log (log_time, proc_name, rows_loaded, message)
        VALUES (GETDATE(), 'usp_LoadFactSales', @after - @before, 'Incremental load OK');

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO