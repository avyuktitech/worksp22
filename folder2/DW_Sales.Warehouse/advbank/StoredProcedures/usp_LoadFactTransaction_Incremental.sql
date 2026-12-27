CREATE   PROCEDURE advbank.usp_LoadFactTransaction_Incremental
    @BatchSize int = 3000
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Last   int;
    DECLARE @Upper  int;
    DECLARE @NewMax int;
    DECLARE @Ins    int;
    DECLARE @Rej    int;
    DECLARE @Start  datetime2(6) = SYSDATETIME();
    DECLARE @Err    varchar(500);

    BEGIN TRY
        BEGIN TRANSACTION;

        SELECT @Last = LastLoadedKey FROM advcommon.Watermark WHERE SourceName = 'advbank.SrcTxn';
        SET @Upper = @Last + @BatchSize;

        -- Highest id inside this batch window (stays at @Last when there is nothing new).
        SELECT @NewMax = ISNULL(MAX(TxnID), @Last) FROM advbank.SrcTxn WHERE TxnID > @Last AND TxnID <= @Upper;

        -- GOOD ROWS - note the point-in-time join to the SCD2 dimension.
        INSERT INTO advbank.FactTransaction (TxnID, DateKey, AccountKey, CustomerKey, TxnTypeKey, Amount, SignedAmount)
        SELECT s.TxnID, d.DateKey, a.AccountKey, c.CustomerKey, t.TxnTypeKey, s.Amount,
               CAST(s.Amount * t.Direction AS decimal(14,2))
        FROM advbank.SrcTxn      AS s
        JOIN advcommon.DimDate   AS d ON d.FullDate    = s.TxnDate
        JOIN advbank.DimAccount  AS a ON a.AccountNo   = s.AccountNo
        JOIN advbank.DimTxnType  AS t ON t.TxnTypeName = s.TxnTypeName
        JOIN advbank.DimCustomer AS c ON c.CustomerID  = a.CustomerID
                                     AND s.TxnDate BETWEEN c.EffectiveFrom AND c.EffectiveTo
        WHERE s.TxnID > @Last AND s.TxnID <= @Upper;

        -- BAD ROWS - anything in the window that did not land in the fact (anti-join on TxnID).
        INSERT INTO advbank.TxnReject (TxnID, TxnDate, AccountNo, TxnTypeName, Amount, Reason, RejectedAt)
        SELECT s.TxnID, s.TxnDate, s.AccountNo, s.TxnTypeName, s.Amount,
               CASE WHEN NOT EXISTS (SELECT 1 FROM advbank.DimAccount a WHERE a.AccountNo = s.AccountNo)
                         THEN 'Unknown account number'
                    WHEN NOT EXISTS (SELECT 1 FROM advbank.DimTxnType t WHERE t.TxnTypeName = s.TxnTypeName)
                         THEN 'Unknown transaction type'
                    ELSE 'No customer version valid on transaction date' END,
               SYSDATETIME()
        FROM advbank.SrcTxn AS s
        WHERE s.TxnID > @Last AND s.TxnID <= @Upper
          AND s.TxnID NOT IN (SELECT TxnID FROM advbank.FactTransaction WHERE TxnID > @Last AND TxnID <= @Upper);

        SELECT @Ins = COUNT(*) FROM advbank.FactTransaction WHERE TxnID > @Last AND TxnID <= @Upper;
        SELECT @Rej = COUNT(*) FROM advbank.TxnReject       WHERE TxnID > @Last AND TxnID <= @Upper;

        -- ADVANCE THE WATERMARK (inside the same transaction as the data).
        UPDATE advcommon.Watermark
        SET LastLoadedKey = @NewMax, UpdatedAt = SYSDATETIME()
        WHERE SourceName = 'advbank.SrcTxn';

        COMMIT TRANSACTION;

        EXEC advcommon.usp_LogEtl 'advbank.usp_LoadFactTransaction_Incremental', 'Success', @Ins, @Rej, 'OK', @Start;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
        EXEC advcommon.usp_LogEtl 'advbank.usp_LoadFactTransaction_Incremental', 'Failed', 0, 0, @Err, @Start;
        THROW;
    END CATCH
END;

GO