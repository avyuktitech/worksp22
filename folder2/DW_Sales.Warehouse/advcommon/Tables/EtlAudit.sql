CREATE TABLE [advcommon].[EtlAudit] (
    [AuditID]      INT           NOT NULL,
    [ProcName]     VARCHAR (100) NOT NULL,
    [StartTime]    DATETIME2 (6) NOT NULL,
    [EndTime]      DATETIME2 (6) NOT NULL,
    [RowsInserted] INT           NOT NULL,
    [RowsRejected] INT           NOT NULL,
    [Status]       VARCHAR (20)  NOT NULL,
    [Message]      VARCHAR (500) NULL
);


GO