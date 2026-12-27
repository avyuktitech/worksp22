CREATE PROCEDURE bank.usp_Load_DimCustomer_SCD2
    @LoadDate DATE
AS
BEGIN
    DECLARE @MaxKey INT, @closed INT, @before INT, @after INT;

    BEGIN TRY
        BEGIN TRANSACTION;

        SET @before = (SELECT COUNT(*) FROM bank.DimCustomer);
        SET @closed = (SELECT COUNT(*)
                       FROM bank.DimCustomer d
                       JOIN stg.customer_snapshot s ON s.CustomerID = d.CustomerID
                       WHERE d.IsCurrent = 1
                         AND (d.Segment <> s.Segment OR d.BranchCode <> s.BranchCode));

        -- 1) Close the old version of changed customers
        UPDATE d
        SET EffectiveTo = DATEADD(DAY, -1, @LoadDate),
            IsCurrent   = 0
        FROM bank.DimCustomer d
        JOIN stg.customer_snapshot s ON s.CustomerID = d.CustomerID
        WHERE d.IsCurrent = 1
          AND (d.Segment <> s.Segment OR d.BranchCode <> s.BranchCode);

        -- 2) Insert new versions (new customers + customers just closed)
        SET @MaxKey = (SELECT ISNULL(MAX(CustomerKey), 0) FROM bank.DimCustomer);

        INSERT INTO bank.DimCustomer
              (CustomerKey, CustomerID, CustomerName, Segment, BranchCode, BranchName, EffectiveFrom, EffectiveTo, IsCurrent)
        SELECT @MaxKey + ROW_NUMBER() OVER (ORDER BY s.CustomerID),
               s.CustomerID, s.CustomerName, s.Segment, s.BranchCode, s.BranchName,
               @LoadDate, CAST('9999-12-31' AS DATE), 1
        FROM stg.customer_snapshot s
        WHERE NOT EXISTS (SELECT 1 FROM bank.DimCustomer d
                          WHERE d.CustomerID = s.CustomerID AND d.IsCurrent = 1);

        SET @after = (SELECT COUNT(*) FROM bank.DimCustomer);

        INSERT INTO bank.etl_log (log_time, proc_name, load_date, rows_closed, rows_added)
        VALUES (GETDATE(), 'usp_Load_DimCustomer_SCD2', @LoadDate, @closed, @after - @before);

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO