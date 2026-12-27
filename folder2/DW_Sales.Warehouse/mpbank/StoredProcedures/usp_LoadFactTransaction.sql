CREATE   PROCEDURE mpbank.usp_LoadFactTransaction
    @FromDate date,
    @ToDate   date
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @FromKey int = YEAR(@FromDate) * 10000 + MONTH(@FromDate) * 100 + DAY(@FromDate);
    DECLARE @ToKey   int = YEAR(@ToDate)   * 10000 + MONTH(@ToDate)   * 100 + DAY(@ToDate);

    BEGIN TRY
        BEGIN TRANSACTION;

        -- 1) Clear the slice so the procedure can be re-run safely.
        DELETE FROM mpbank.FactTransaction WHERE DateKey BETWEEN @FromKey AND @ToKey;
        DELETE FROM mpbank.TxnReject       WHERE TxnDate BETWEEN @FromDate AND @ToDate;

        -- 2) Good rows: every business key resolves to a dimension row.
        INSERT INTO mpbank.FactTransaction (TxnID, DateKey, AccountKey, TxnTypeKey, Amount, SignedAmount)
        SELECT s.TxnID, d.DateKey, a.AccountKey, t.TxnTypeKey, s.Amount,
               CAST(s.Amount * t.Direction AS decimal(14,2))
        FROM mpbank.StgTxn      AS s
        JOIN mpcommon.DimDate   AS d ON d.FullDate    = s.TxnDate
        JOIN mpbank.DimAccount  AS a ON a.AccountNo   = s.AccountNo
        JOIN mpbank.DimTxnType  AS t ON t.TxnTypeName = s.TxnTypeName
        WHERE s.TxnDate BETWEEN @FromDate AND @ToDate;

        -- 3) Bad rows: LEFT JOIN + "dimension key IS NULL" finds what failed to match.
        INSERT INTO mpbank.TxnReject (TxnID, TxnDate, AccountNo, TxnTypeName, Amount, Reason, RejectedAt)
        SELECT s.TxnID, s.TxnDate, s.AccountNo, s.TxnTypeName, s.Amount,
               CASE WHEN a.AccountKey IS NULL THEN 'Unknown account number'
                    ELSE 'Unknown transaction type' END,
               SYSDATETIME()
        FROM mpbank.StgTxn      AS s
        LEFT JOIN mpbank.DimAccount AS a ON a.AccountNo   = s.AccountNo
        LEFT JOIN mpbank.DimTxnType AS t ON t.TxnTypeName = s.TxnTypeName
        WHERE s.TxnDate BETWEEN @FromDate AND @ToDate
          AND (a.AccountKey IS NULL OR t.TxnTypeKey IS NULL);

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO