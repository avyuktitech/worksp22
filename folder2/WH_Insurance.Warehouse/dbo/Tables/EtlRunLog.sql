CREATE TABLE [dbo].[EtlRunLog] (
    [LogTime]       DATETIME2 (6)  NOT NULL,
    [PipelineName]  VARCHAR (200)  NOT NULL,
    [PipelineRunID] VARCHAR (100)  NULL,
    [RunDate]       DATE           NULL,
    [Status]        VARCHAR (20)   NOT NULL,
    [RowsLoaded]    INT            NULL,
    [Message]       VARCHAR (4000) NULL
);


GO