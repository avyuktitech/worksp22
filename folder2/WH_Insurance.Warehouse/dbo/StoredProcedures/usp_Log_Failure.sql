CREATE PROCEDURE dbo.usp_Log_Failure
    @PipelineName  varchar(200),
    @PipelineRunID varchar(100),
    @RunDate       date,
    @Message       varchar(4000)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.EtlRunLog (LogTime, PipelineName, PipelineRunID, RunDate, Status, RowsLoaded, Message)
    VALUES (SYSDATETIME(), @PipelineName, @PipelineRunID, @RunDate, 'Failed', 0, LEFT(@Message, 4000));
END;

GO