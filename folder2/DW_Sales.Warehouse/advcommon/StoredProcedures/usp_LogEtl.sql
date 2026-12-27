CREATE   PROCEDURE advcommon.usp_LogEtl
    @ProcName     varchar(100),
    @Status       varchar(20),
    @RowsInserted int,
    @RowsRejected int,
    @Message      varchar(500),
    @StartTime    datetime2(6)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Id int;
    SELECT @Id = ISNULL(MAX(AuditID), 0) + 1 FROM advcommon.EtlAudit;     -- simple sequence (one job at a time)

    INSERT INTO advcommon.EtlAudit (AuditID, ProcName, StartTime, EndTime, RowsInserted, RowsRejected, Status, Message)
    SELECT @Id, @ProcName, @StartTime, SYSDATETIME(), @RowsInserted, @RowsRejected, @Status, @Message;
END;

GO