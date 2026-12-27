CREATE TABLE [dbo].[FactClaim] (
    [RunDate]       DATE            NOT NULL,
    [ClaimID]       VARCHAR (20)    NOT NULL,
    [PolicyID]      VARCHAR (10)    NOT NULL,
    [Product]       VARCHAR (20)    NOT NULL,
    [Region]        VARCHAR (20)    NOT NULL,
    [ClaimDate]     DATE            NOT NULL,
    [ClaimStatus]   VARCHAR (20)    NOT NULL,
    [ClaimAmount]   DECIMAL (14, 2) NOT NULL,
    [PaidAmount]    DECIMAL (14, 2) NOT NULL,
    [PipelineRunID] VARCHAR (100)   NULL,
    [LoadedAt]      DATETIME2 (6)   NOT NULL
);


GO