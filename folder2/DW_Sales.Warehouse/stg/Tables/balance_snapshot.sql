CREATE TABLE [stg].[balance_snapshot] (
    [SnapshotDate]  DATE            NOT NULL,
    [AccountID]     VARCHAR (10)    NOT NULL,
    [AccountType]   VARCHAR (20)    NULL,
    [CustomerID]    VARCHAR (10)    NOT NULL,
    [BalanceAmount] DECIMAL (14, 2) NOT NULL
);


GO