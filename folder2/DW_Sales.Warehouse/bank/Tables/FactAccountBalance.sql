CREATE TABLE [bank].[FactAccountBalance] (
    [DateKey]       INT             NOT NULL,
    [AccountKey]    INT             NOT NULL,
    [CustomerKey]   INT             NOT NULL,
    [BalanceAmount] DECIMAL (14, 2) NOT NULL
);


GO