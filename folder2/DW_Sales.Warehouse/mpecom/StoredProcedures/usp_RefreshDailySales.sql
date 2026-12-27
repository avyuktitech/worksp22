CREATE   PROCEDURE mpecom.usp_RefreshDailySales
AS
BEGIN
    SET NOCOUNT ON;
    BEGIN TRY
        BEGIN TRANSACTION;

        TRUNCATE TABLE mpecom.DailySales;

        INSERT INTO mpecom.DailySales (OrderDate, Orders, Units, Revenue, ReturnedValue, RefreshedAt)
        SELECT OrderDate,
               COUNT(DISTINCT OrderID),
               SUM(Qty),
               SUM(RealisedRevenue),
               SUM(CASE WHEN IsReturned = 1 THEN NetAmount ELSE 0 END),
               SYSDATETIME()
        FROM mpecom.vw_OrderLineDetail
        GROUP BY OrderDate;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO