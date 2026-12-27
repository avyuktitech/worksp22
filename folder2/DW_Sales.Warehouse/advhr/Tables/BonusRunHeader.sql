CREATE TABLE [advhr].[BonusRunHeader] (
    [RunID]       INT              NOT NULL,
    [ReviewYear]  INT              NOT NULL,
    [PoolBudget]  DECIMAL (14, 2)  NULL,
    [ScaleFactor] DECIMAL (18, 10) NOT NULL,
    [TotalRaw]    DECIMAL (14, 2)  NOT NULL,
    [TotalFinal]  DECIMAL (14, 2)  NOT NULL,
    [Status]      VARCHAR (20)     NOT NULL,
    [CreatedAt]   DATETIME2 (6)    NOT NULL,
    [ApprovedBy]  VARCHAR (100)    NULL,
    [ApprovedAt]  DATETIME2 (6)    NULL
);


GO