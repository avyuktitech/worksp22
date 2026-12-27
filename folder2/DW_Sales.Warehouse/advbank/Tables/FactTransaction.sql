CREATE TABLE [advbank].[FactTransaction] (
    [TxnID]        INT             NOT NULL,
    [DateKey]      INT             NOT NULL,
    [AccountKey]   INT             NOT NULL,
    [CustomerKey]  INT             NOT NULL,
    [TxnTypeKey]   INT             NOT NULL,
    [Amount]       DECIMAL (14, 2) NOT NULL,
    [SignedAmount] DECIMAL (14, 2) NOT NULL
);


GO