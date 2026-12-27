CREATE TABLE [advcommon].[Watermark] (
    [SourceName]    VARCHAR (100) NOT NULL,
    [LastLoadedKey] INT           NOT NULL,
    [UpdatedAt]     DATETIME2 (6) NOT NULL
);


GO