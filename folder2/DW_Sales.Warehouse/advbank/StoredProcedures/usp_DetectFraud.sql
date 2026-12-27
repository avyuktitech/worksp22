CREATE   PROCEDURE advbank.usp_DetectFraud
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Base  int;
    DECLARE @Total int;
    DECLARE @Start datetime2(6) = SYSDATETIME();
    DECLARE @Err   varchar(500);

    BEGIN TRY
        BEGIN TRANSACTION;

        TRUNCATE TABLE advbank.FraudAlert;

        -- R1: VELOCITY - four or more outgoing transactions on one account in one day.
        SELECT @Base = ISNULL(MAX(AlertID), 0) FROM advbank.FraudAlert;
        INSERT INTO advbank.FraudAlert (AlertID, RuleCode, AccountKey, TxnID, AlertDate, Severity, Detail, CreatedAt)
        SELECT CAST(@Base + ROW_NUMBER() OVER (ORDER BY v.AccountKey, v.FullDate) AS int),
               'R1_VELOCITY', v.AccountKey, CAST(NULL AS int), v.FullDate, 'High',
               'Outgoing transactions in one day: ' + CAST(v.txn_count AS varchar(10)) + ', total ' + CAST(v.total_out AS varchar(30)),
               SYSDATETIME()
        FROM (
            SELECT f.AccountKey, d.FullDate, COUNT(*) AS txn_count, SUM(f.Amount) AS total_out
            FROM advbank.FactTransaction AS f
            JOIN advcommon.DimDate  AS d ON d.DateKey    = f.DateKey
            JOIN advbank.DimTxnType AS t ON t.TxnTypeKey = f.TxnTypeKey
            WHERE t.TxnTypeName IN ('Withdrawal', 'Transfer Out')
            GROUP BY f.AccountKey, d.FullDate
            HAVING COUNT(*) >= 4
        ) AS v;

        -- R2: OUTLIER - amount more than 3 standard deviations above the account's own mean.
        SELECT @Base = ISNULL(MAX(AlertID), 0) FROM advbank.FraudAlert;
        INSERT INTO advbank.FraudAlert (AlertID, RuleCode, AccountKey, TxnID, AlertDate, Severity, Detail, CreatedAt)
        SELECT CAST(@Base + ROW_NUMBER() OVER (ORDER BY z.TxnID) AS int),
               'R2_OUTLIER', z.AccountKey, z.TxnID, z.FullDate, 'Medium',
               'Amount ' + CAST(z.Amount AS varchar(30)) + ' is ' + CAST(CAST(z.zscore AS decimal(8,2)) AS varchar(20))
                         + ' standard deviations above the account average',
               SYSDATETIME()
        FROM (
            SELECT s.TxnID, s.AccountKey, s.FullDate, s.Amount,
                   (s.amt - s.mean_amt)
                   / NULLIF(SQRT(CASE WHEN s.mean_sq - s.mean_amt * s.mean_amt > 0
                                      THEN s.mean_sq - s.mean_amt * s.mean_amt ELSE 0 END), 0) AS zscore
            FROM (
                SELECT f.TxnID, f.AccountKey, d.FullDate, f.Amount,
                       CAST(f.Amount AS float) AS amt,
                       AVG(CAST(f.Amount AS float)) OVER (PARTITION BY f.AccountKey)                              AS mean_amt,
                       AVG(CAST(f.Amount AS float) * CAST(f.Amount AS float)) OVER (PARTITION BY f.AccountKey)    AS mean_sq
                FROM advbank.FactTransaction AS f
                JOIN advcommon.DimDate AS d ON d.DateKey = f.DateKey
            ) AS s
        ) AS z
        WHERE z.zscore > 3;

        -- R3: STRUCTURING - three or more deposits of 8,000 - 9,999.99 on one account in one month.
        SELECT @Base = ISNULL(MAX(AlertID), 0) FROM advbank.FraudAlert;
        INSERT INTO advbank.FraudAlert (AlertID, RuleCode, AccountKey, TxnID, AlertDate, Severity, Detail, CreatedAt)
        SELECT CAST(@Base + ROW_NUMBER() OVER (ORDER BY g.AccountKey, g.last_date) AS int),
               'R3_STRUCTURING', g.AccountKey, CAST(NULL AS int), g.last_date, 'High',
               'Deposits just under 10,000 in one month: ' + CAST(g.deposits AS varchar(10)) + ', total ' + CAST(g.total AS varchar(30)),
               SYSDATETIME()
        FROM (
            SELECT f.AccountKey, d.YearNumber, d.MonthNumber, COUNT(*) AS deposits, SUM(f.Amount) AS total, MAX(d.FullDate) AS last_date
            FROM advbank.FactTransaction AS f
            JOIN advcommon.DimDate  AS d ON d.DateKey    = f.DateKey
            JOIN advbank.DimTxnType AS t ON t.TxnTypeKey = f.TxnTypeKey
            WHERE t.TxnTypeName = 'Deposit' AND f.Amount >= 8000 AND f.Amount < 10000
            GROUP BY f.AccountKey, d.YearNumber, d.MonthNumber
            HAVING COUNT(*) >= 3
        ) AS g;

        SELECT @Total = COUNT(*) FROM advbank.FraudAlert;
        COMMIT TRANSACTION;
        EXEC advcommon.usp_LogEtl 'advbank.usp_DetectFraud', 'Success', @Total, 0, 'OK', @Start;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @Err = LEFT(CAST(ERROR_MESSAGE() AS varchar(4000)), 500);
        EXEC advcommon.usp_LogEtl 'advbank.usp_DetectFraud', 'Failed', 0, 0, @Err, @Start;
        THROW;
    END CATCH
END;

GO