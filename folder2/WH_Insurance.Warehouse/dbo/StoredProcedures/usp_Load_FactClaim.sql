CREATE PROCEDURE dbo.usp_Load_FactClaim
    @RunDate       date,
    @PipelineRunID varchar(100)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @rows int;

    BEGIN TRY
        BEGIN TRANSACTION;

        DELETE FROM dbo.FactClaim WHERE RunDate = @RunDate;

        INSERT INTO dbo.FactClaim
            (RunDate, ClaimID, PolicyID, Product, Region, ClaimDate, ClaimStatus,
             ClaimAmount, PaidAmount, PipelineRunID, LoadedAt)
        SELECT @RunDate, c.claim_id, c.policy_id, p.product, p.region,
               CAST(c.claim_date AS date), c.claim_status,
               CAST(c.claim_amount AS decimal(14,2)),
               CAST(ISNULL(y.paid, 0) AS decimal(14,2)),
               @PipelineRunID, SYSDATETIME()
        FROM LH_Insurance.dbo.silver_claims   AS c
        JOIN LH_Insurance.dbo.silver_policies AS p
             ON p.policy_id = c.policy_id AND p.load_date = c.load_date
        LEFT JOIN (SELECT claim_id, load_date, SUM(paid_amount) AS paid
                   FROM LH_Insurance.dbo.silver_payments
                   GROUP BY claim_id, load_date) AS y
             ON y.claim_id = c.claim_id AND y.load_date = c.load_date
        WHERE c.load_date = @RunDate;

        SET @rows = (SELECT COUNT(*) FROM dbo.FactClaim WHERE RunDate = @RunDate);

        IF @rows = 0
            THROW 50001, 'No silver claims found for this RunDate - check the lakehouse SQL endpoint sync.', 1;

        INSERT INTO dbo.EtlRunLog (LogTime, PipelineName, PipelineRunID, RunDate, Status, RowsLoaded, Message)
        VALUES (SYSDATETIME(), 'PL_Master_Insurance', @PipelineRunID, @RunDate, 'Succeeded', @rows, 'FactClaim loaded');

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END;

GO