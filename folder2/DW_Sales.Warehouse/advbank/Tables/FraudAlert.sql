CREATE TABLE [advbank].[FraudAlert] (
    [AlertID]    INT           NOT NULL,
    [RuleCode]   VARCHAR (20)  NOT NULL,
    [AccountKey] INT           NOT NULL,
    [TxnID]      INT           NULL,
    [AlertDate]  DATE          NOT NULL,
    [Severity]   VARCHAR (10)  NOT NULL,
    [Detail]     VARCHAR (200) NOT NULL,
    [CreatedAt]  DATETIME2 (6) NOT NULL
);


GO