CREATE TABLE [mpbank].[DimAccount] (
    [AccountKey]  INT          NOT NULL,
    [AccountNo]   VARCHAR (12) NOT NULL,
    [CustomerKey] INT          NOT NULL,
    [AccountType] VARCHAR (20) NOT NULL,
    [OpenDate]    DATE         NOT NULL
);


GO