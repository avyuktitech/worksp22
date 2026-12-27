CREATE PROCEDURE bank.usp_Load_FactAccountBalance
    @SnapshotDate DATE
AS
BEGIN
    BEGIN TRY
        BEGIN TRANSACTION;

        -- idempotent: remove the date first so re-runs do not duplicate
        DELETE FROM bank.FactAccountBalance
        WHERE DateKey = YEAR(@SnapshotDate) * 10000 + MONTH(@SnapshotDate) * 100 + DAY(@SnapshotDate);

        INSERT INTO bank.FactAccountBalance (DateKey, AccountKey, CustomerKey, BalanceAmount)
        SELECT dd.DateKey, a.AccountKey, c.CustomerKey, b.BalanceAmount
        FROM stg.balance_snapshot b
        JOIN bank.DimDate     dd ON dd.FullDate  = b.SnapshotDate
        JOIN bank.DimAccount  a  ON a.AccountID  = b.AccountID
        JOIN bank.DimCustomer c  ON c.CustomerID = b.CustomerID
                                AND b.SnapshotDate BETWEEN c.EffectiveFrom AND c.EffectiveTo
        WHERE b.SnapshotDate = @SnapshotDate;

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO