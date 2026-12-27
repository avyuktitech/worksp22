CREATE   PROCEDURE advbank.usp_LoadDimCustomer_SCD2
    @LoadDate date
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @High   date = '9999-12-31';
    DECLARE @MaxKey int;
    DECLARE @Rows   int;
    DECLARE @Start  datetime2(6) = SYSDATETIME();
    DECLARE @Err    varchar(500);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 1) EXPIRE: customers whose Segment or KYCRisk differs from the current version.
        UPDATE advbank.DimCustomer
        SET EffectiveTo = DATEADD(day, -1, @LoadDate), IsCurrent = 0
        WHERE IsCurrent = 1
          AND CustomerID IN (
                SELECT s.CustomerID
                FROM advbank.StgCustomer AS s
                JOIN advbank.DimCustomer AS d ON d.CustomerID = s.CustomerID AND d.IsCurrent = 1
                WHERE s.Segment <> d.Segment OR s.KYCRisk <> d.KYCRisk
              );

        -- 2) INSERT: a new current version for everyone without a current row (new + just-expired).
        SELECT @MaxKey = ISNULL(MAX(CustomerKey), 0) FROM advbank.DimCustomer;

        INSERT INTO advbank.DimCustomer (CustomerKey, CustomerID, FullName, Segment, KYCRisk, EffectiveFrom, EffectiveTo, IsCurrent)
        SELECT CAST(@MaxKey + ROW_NUMBER() OVER (ORDER BY s.CustomerID) AS int),
               s.CustomerID, s.FullName, s.Segment, s.KYCRisk, @LoadDate, @High, 1
        FROM advbank.StgCustomer AS s
        WHERE NOT EXISTS (SELECT 1 FROM advbank.DimCustomer AS d WHERE d.CustomerID = s.CustomerID AND d.IsCurrent = 1);

        SELECT @Rows = COUNT(*) FROM advbank.DimCustomer WHERE EffectiveFrom = @LoadDate;   -- versions created on this date

        COMMIT TRANSACTION;
        EXEC advcommon.usp_LogEtl 'advbank.usp_LoadDimCustomer_SCD2', 'Success', @Rows, 0, 'OK', @Start;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
        EXEC advcommon.usp_LogEtl 'advbank.usp_LoadDimCustomer_SCD2', 'Failed', 0, 0, @Err, @Start;   -- logged AFTER rollback
        THROW;
    END CATCH
END;

GO